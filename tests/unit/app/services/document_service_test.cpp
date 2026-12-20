#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <limits>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <thread>
#include <catch2/catch_test_macros.hpp>
#include <yams/api/content_store_builder.h>
#include <yams/app/services/graph_query_service.hpp>
#include <yams/app/services/services.hpp>
#include <yams/app/services/session_service.hpp>
#include <yams/app/services/verified_blob_cache.hpp>
#include <yams/compat/unistd.h>
#include <yams/compression/compression_header.h>
#include <yams/compression/framed_payload.h>
#include <yams/config/schema_profiles.h>
#include <yams/core/cpp23_features.hpp>
#include <yams/daemon/components/WriteCoordinator.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_insert_writer.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/migration.h>
#include <yams/search/search_engine.h>
#include <yams/storage/corpus_stats.h>
#include <yams/vector/vector_database.h>

#include "tests/common/test_helpers_catch2.h"

using namespace yams;
using namespace yams::app::services;
using namespace yams::metadata;
using namespace yams::api;

struct DocumentFixture {
    DocumentFixture() {
        setupTestEnvironment();
        setupDatabase();
        setupServices();
        setupTestDocuments();
    }

    ~DocumentFixture() {
        documentService_.reset();
        searchEngine_.reset();
        contentStore_.reset();

        // Clear all shared_ptr refs to metadataRepo BEFORE pool/database
        // destruction.  appContext_ holds its own copy of the shared_ptr,
        // and C++ destroys members in reverse declaration order — but
        // appContext_ is declared AFTER pool_, so pool_ would be destroyed
        // while appContext_ still owns a MetadataRepository that references it.
        metadataRepo_.reset();
        appContext_ = {}; // drops shared_ptr copies held by AppContext

        if (pool_) {
            pool_->shutdown();
            pool_.reset();
        }
        if (database_) {
            database_->close();
            database_.reset();
        }

        if (!testDir_.empty() && std::filesystem::exists(testDir_)) {
            std::error_code ec;
            std::filesystem::remove_all(testDir_, ec);
        }
    }

    void setupTestEnvironment() {
        auto pid = std::to_string(::getpid());
        auto timestamp =
            std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
        // Canonical: macOS temp is a /var -> /private/var symlink and Windows temp can be an 8.3
        // short name; the code under test reports canonical paths.
        testDir_ = std::filesystem::weakly_canonical(std::filesystem::temp_directory_path()) /
                   ("document_service_test_" + pid + "_" + timestamp);

        std::error_code ec;
        std::filesystem::create_directories(testDir_, ec);
        REQUIRE_FALSE(ec);
    }

    void setupDatabase() {
        dbPath_ = std::filesystem::absolute(testDir_ / "test.db");
        database_ = std::make_unique<Database>();
        auto openResult = database_->open(dbPath_.string(), ConnectionMode::Create);
        REQUIRE(openResult);

        ConnectionPoolConfig poolConfig;
        poolConfig.maxConnections = 4;
        pool_ = std::make_unique<ConnectionPool>(dbPath_.string(), poolConfig);
        metadataRepo_ = std::make_shared<MetadataRepository>(*pool_);

        MigrationManager mm(*database_);
        auto initResult = mm.initialize();
        REQUIRE(initResult);

        mm.registerMigrations(YamsMetadataMigrations::getAllMigrations());
        auto migrateResult = mm.migrate();
        REQUIRE(migrateResult);
    }

    void setupServices() {
        ContentStoreBuilder builder;
        auto storeResult = builder.withStoragePath(testDir_ / "storage")
                               .withChunkSize(65536)
                               .withCompression(true)
                               .withDeduplication(true)
                               .build();
        REQUIRE(storeResult);

        auto& uniqueStore = storeResult.value();
        contentStore_ = std::shared_ptr<IContentStore>(
            const_cast<std::unique_ptr<IContentStore>&>(uniqueStore).release());

        searchEngine_ = nullptr;

        appContext_.store = contentStore_;
        appContext_.metadataRepo = metadataRepo_;
        appContext_.searchEngine = searchEngine_;

        documentService_ = makeDocumentService(appContext_);
    }

    void setupTestDocuments() {
        auto testFile1 = testDir_ / "test1.txt";
        auto testFile2 = testDir_ / "test2.md";
        auto testFile3 = testDir_ / "libsample.so";

        std::ofstream{testFile1} << "Test document content for retrieval testing";
        std::ofstream{testFile2} << "Another test document with different content";
        {
            std::ofstream binary(testFile3, std::ios::binary);
            const unsigned char elfBytes[] = {0x7F, 0x45, 0x4C, 0x46, 0x02, 0x01, 0x01, 0x00};
            binary.write(reinterpret_cast<const char*>(elfBytes), sizeof(elfBytes));
        }

        StoreDocumentRequest storeReq1;
        storeReq1.path = testFile1.string();
        storeReq1.tags = {"test", "document"};
        storeReq1.metadata = {{"owner", "trace"}, {"source", "note"}, {"task", "alpha"}};
        storeReq1.sessionId = "session-a";

        StoreDocumentRequest storeReq2;
        storeReq2.path = testFile2.string();
        storeReq2.tags = {"test", "markdown"};
        storeReq2.metadata = {{"owner", "trace"}, {"source", "code"}, {"task", "beta"}};
        storeReq2.sessionId = "session-b";

        StoreDocumentRequest storeReq3;
        storeReq3.path = testFile3.string();
        storeReq3.tags = {"test", "binary"};

        auto result1 = documentService_->store(storeReq1);
        auto result2 = documentService_->store(storeReq2);
        auto result3 = documentService_->store(storeReq3);

        REQUIRE(result1);
        REQUIRE(result2);
        REQUIRE(result3);

        testHash1_ = result1.value().hash;
        testHash2_ = result2.value().hash;
    }

    std::string createTestContent(std::string_view identifier) {
        return std::string("Test content for document: ") + std::string(identifier) +
               " created at " +
               std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
    }

    std::filesystem::path testDir_;
    std::filesystem::path dbPath_;
    std::unique_ptr<Database> database_;
    std::unique_ptr<ConnectionPool> pool_;
    std::shared_ptr<MetadataRepository> metadataRepo_;
    std::shared_ptr<IContentStore> contentStore_;
    std::shared_ptr<search::SearchEngine> searchEngine_;
    AppContext appContext_;
    std::shared_ptr<IDocumentService> documentService_;
    std::string testHash1_;
    std::string testHash2_;
};

class RemoveFailingContentStore : public IContentStore {
public:
    RemoveFailingContentStore(std::shared_ptr<IContentStore> inner, std::string failHash,
                              Error error)
        : inner_(std::move(inner)), failHash_(std::move(failHash)), error_(std::move(error)) {}

    Result<StoreResult> store(const std::filesystem::path& path, const ContentMetadata& metadata,
                              yams::api::ProgressCallback progress) override {
        return inner_->store(path, metadata, progress);
    }

    Result<RetrieveResult> retrieve(const std::string& hash,
                                    const std::filesystem::path& outputPath,
                                    yams::api::ProgressCallback progress) override {
        return inner_->retrieve(hash, outputPath, progress);
    }

    Result<StoreResult> storeStream(std::istream& stream, const ContentMetadata& metadata,
                                    yams::api::ProgressCallback progress) override {
        return inner_->storeStream(stream, metadata, progress);
    }

    Result<RetrieveResult> retrieveStream(const std::string& hash, std::ostream& output,
                                          yams::api::ProgressCallback progress) override {
        return inner_->retrieveStream(hash, output, progress);
    }

    Result<StoreResult> storeBytes(std::span<const std::byte> data,
                                   const ContentMetadata& metadata) override {
        return inner_->storeBytes(data, metadata);
    }

    Result<std::vector<std::byte>> retrieveBytes(const std::string& hash) override {
        return inner_->retrieveBytes(hash);
    }

    Result<std::vector<std::byte>> retrieveBytesPrefix(const std::string& hash,
                                                       std::size_t maxBytes) override {
        return inner_->retrieveBytesPrefix(hash, maxBytes);
    }

    Result<RawContent> retrieveRaw(const std::string& hash) override {
        return inner_->retrieveRaw(hash);
    }

    std::future<Result<RawContent>> retrieveRawAsync(const std::string& hash) override {
        return inner_->retrieveRawAsync(hash);
    }

    Result<bool> exists(const std::string& hash) const override { return inner_->exists(hash); }

    Result<bool> remove(const std::string& hash) override {
        if (hash == failHash_) {
            return error_;
        }
        return inner_->remove(hash);
    }

    Result<ContentMetadata> getMetadata(const std::string& hash) const override {
        return inner_->getMetadata(hash);
    }

    Result<void> updateMetadata(const std::string& hash, const ContentMetadata& metadata) override {
        return inner_->updateMetadata(hash, metadata);
    }

    std::vector<Result<StoreResult>>
    storeBatch(const std::vector<std::filesystem::path>& paths,
               const std::vector<ContentMetadata>& metadata) override {
        return inner_->storeBatch(paths, metadata);
    }

    std::vector<Result<bool>> removeBatch(const std::vector<std::string>& hashes) override {
        return inner_->removeBatch(hashes);
    }

    ContentStoreStats getStats() const override { return inner_->getStats(); }

    HealthStatus checkHealth() const override { return inner_->checkHealth(); }

    Result<void> verify(yams::api::ProgressCallback progress) override {
        return inner_->verify(progress);
    }

    Result<void> compact(yams::api::ProgressCallback progress) override {
        return inner_->compact(progress);
    }

    Result<void> garbageCollect(yams::api::ProgressCallback progress) override {
        return inner_->garbageCollect(progress);
    }

private:
    std::shared_ptr<IContentStore> inner_;
    std::string failHash_;
    Error error_;
};

TEST_CASE("DocumentService batches content before metadata publication",
          "[document][service][batch][publication]") {
    DocumentFixture fixture;
    auto metadataWriter = std::make_shared<MetadataInsertWriter>(
        fixture.metadataRepo_, MetadataInsertWriter::Options{
                                   .maxBatchCount = 8, .maxDelay = std::chrono::milliseconds{5}});
    fixture.appContext_.metadataInsertWriter = metadataWriter;
    fixture.documentService_ = makeDocumentService(fixture.appContext_);
    metadataWriter->resetMetrics();
    resetDocumentStorePhaseTimings();

    std::vector<StoreDocumentRequest> requests;
    for (int i = 0; i < 2; ++i) {
        auto path = fixture.testDir_ / ("document-batch-" + std::to_string(i) + ".txt");
        std::ofstream(path) << "document batch " << i;
        StoreDocumentRequest request;
        request.path = path.string();
        request.snapshotId = "document-service-batch";
        request.skipInlineContentIndexing = true;
        requests.push_back(std::move(request));
    }

    auto results = fixture.documentService_->storeBatch(requests);
    REQUIRE((results.size() == requests.size()));
    for (const auto& result : results) {
        REQUIRE(result.has_value());
        REQUIRE((result.value().documentId > 0));
        auto document = fixture.metadataRepo_->getDocumentByHash(result.value().hash);
        REQUIRE(document.has_value());
        REQUIRE(document.value().has_value());
    }

    const auto metrics = metadataWriter->metricsSnapshot();
    CHECK((metrics.submittedItems == 2));
    CHECK((metrics.completedItems == 2));
    CHECK((metrics.batches == 1));
    CHECK((metrics.maxBatchSize == 2));
    const auto timings = getDocumentStorePhaseTimingsSnapshot();
    CHECK((timings.at("content_store").calls == 1));
    CHECK((timings.at("store_total").calls == 1));
}

TEST_CASE("DocumentService batch reports metadata publication failures",
          "[document][service][batch][metadata][failure]") {
    DocumentFixture fixture;
    auto metadataWriter = std::make_shared<MetadataInsertWriter>(
        fixture.metadataRepo_, MetadataInsertWriter::Options{
                                   .maxBatchCount = 8, .maxDelay = std::chrono::milliseconds{5}});
    fixture.appContext_.metadataInsertWriter = metadataWriter;
    fixture.documentService_ = makeDocumentService(fixture.appContext_);

    auto conn = fixture.pool_->acquire();
    REQUIRE(conn.has_value());
    REQUIRE((*conn.value())
                ->execute(R"(
        CREATE TRIGGER abort_document_service_batch_insert
        BEFORE INSERT ON documents
        BEGIN
            SELECT RAISE(ABORT, 'injected metadata insert failure');
        END;
    )")
                .has_value());

    std::vector<StoreDocumentRequest> requests;
    for (int i = 0; i < 2; ++i) {
        auto path = fixture.testDir_ / ("metadata-failure-batch-" + std::to_string(i) + ".txt");
        std::ofstream(path) << "document whose metadata insert should fail " << i;
        StoreDocumentRequest request;
        request.path = path.string();
        request.snapshotId = "document-service-metadata-failure";
        request.skipInlineContentIndexing = true;
        requests.push_back(request);
    }

    auto results = fixture.documentService_->storeBatch(requests);
    REQUIRE((results.size() == requests.size()));
    for (const auto& result : results) {
        REQUIRE_FALSE(result.has_value());
        CHECK((result.error().code == ErrorCode::DatabaseError));
        CHECK(
            (result.error().message.find("injected metadata insert failure") != std::string::npos));
    }
}

TEST_CASE("DocumentService batches fuzzy terms at the storage wave boundary",
          "[document][service][batch][symspell]") {
    DocumentFixture fixture;
    auto metadataWriter = std::make_shared<MetadataInsertWriter>(
        fixture.metadataRepo_, MetadataInsertWriter::Options{
                                   .maxBatchCount = 8, .maxDelay = std::chrono::milliseconds{5}});
    boost::asio::io_context io;
    daemon::WriteCoordinator::Config config;
    config.maxBatchDelayMs = std::chrono::milliseconds{1};
    daemon::WriteCoordinator coordinator(io, {}, fixture.metadataRepo_, config);

    fixture.appContext_.metadataInsertWriter = metadataWriter;
    fixture.appContext_.writeCoordinatorProvider = [&coordinator] { return &coordinator; };
    fixture.documentService_ = makeDocumentService(fixture.appContext_);

    std::vector<StoreDocumentRequest> requests;
    constexpr std::size_t kDocumentCount = 4;
    for (std::size_t i = 0; i < kDocumentCount; ++i) {
        auto path = fixture.testDir_ / ("fuzzy-batch-" + std::to_string(i) + ".txt");
        std::ofstream(path) << "fuzzy batch " << i;
        StoreDocumentRequest request;
        request.path = path.string();
        request.snapshotId = "document-service-fuzzy-batch";
        request.skipInlineContentIndexing = true;
        requests.push_back(std::move(request));
    }

    auto results = fixture.documentService_->storeBatch(requests);
    REQUIRE((results.size() == kDocumentCount));
    for (const auto& result : results) {
        REQUIRE(result.has_value());
    }

    coordinator.start();
    std::thread writerLoop([&io] { io.run(); });
    auto flushResult = coordinator.flush(std::chrono::seconds{10});
    coordinator.shutdown();
    io.stop();
    writerLoop.join();
    REQUIRE(flushResult.has_value());

    const auto stats = coordinator.getStats();
    const auto source = std::ranges::find_if(
        stats.hotSources, [](const auto& hotspot) { return hotspot.source == "doc_svc/symspell"; });
    REQUIRE((source != stats.hotSources.end()));
    CHECK((source->batches == 1));
    CHECK((stats.symSpellTermsAdded == kDocumentCount * 2));

    fixture.appContext_.writeCoordinatorProvider = {};
    fixture.documentService_.reset();
}

TEST_CASE("DocumentService initializes fresh path series without follow-up writes",
          "[document][service][batch][versioning]") {
    DocumentFixture fixture;
    auto metadataWriter = std::make_shared<MetadataInsertWriter>(
        fixture.metadataRepo_, MetadataInsertWriter::Options{
                                   .maxBatchCount = 8, .maxDelay = std::chrono::milliseconds{5}});
    boost::asio::io_context io;
    daemon::WriteCoordinator::Config config;
    config.maxBatchDelayMs = std::chrono::milliseconds{1};
    daemon::WriteCoordinator coordinator(io, {}, fixture.metadataRepo_, config);

    fixture.appContext_.metadataInsertWriter = metadataWriter;
    fixture.appContext_.writeCoordinatorProvider = [&coordinator] { return &coordinator; };
    fixture.documentService_ = makeDocumentService(fixture.appContext_);

    std::vector<StoreDocumentRequest> requests;
    constexpr std::size_t kDocumentCount = 4;
    for (std::size_t i = 0; i < kDocumentCount; ++i) {
        auto path = fixture.testDir_ / ("versioned-batch-" + std::to_string(i) + ".txt");
        std::ofstream(path) << "versioned batch " << i;
        StoreDocumentRequest request;
        request.path = path.string();
        request.snapshotId = "document-service-versioned-batch";
        request.skipInlineContentIndexing = true;
        requests.push_back(std::move(request));
    }

    auto results = fixture.documentService_->storeBatch(requests);
    REQUIRE((results.size() == kDocumentCount));

    coordinator.start();
    std::thread writerLoop([&io] { io.run(); });
    auto flushResult = coordinator.flush(std::chrono::seconds{10});
    coordinator.shutdown();
    io.stop();
    writerLoop.join();
    REQUIRE(flushResult.has_value());

    for (std::size_t i = 0; i < kDocumentCount; ++i) {
        REQUIRE(results[i].has_value());
        const auto documentId = results[i].value().documentId;
        auto version = fixture.metadataRepo_->getMetadata(documentId, "version");
        auto latest = fixture.metadataRepo_->getMetadata(documentId, "is_latest");
        auto seriesKey = fixture.metadataRepo_->getMetadata(documentId, "series_key");
        auto document = fixture.metadataRepo_->getDocument(documentId);
        REQUIRE(version.has_value());
        REQUIRE(version.value().has_value());
        REQUIRE(latest.has_value());
        REQUIRE(latest.value().has_value());
        REQUIRE(seriesKey.has_value());
        REQUIRE(seriesKey.value().has_value());
        REQUIRE(document.has_value());
        REQUIRE(document.value().has_value());
        CHECK((version.value()->asInteger() == 1));
        CHECK(latest.value()->asBoolean());
        CHECK((seriesKey.value()->asString() == document.value()->filePath));
    }

    const auto stats = coordinator.getStats();
    CHECK((stats.metadataEntriesSet == 0));
    const auto versioning = std::ranges::find_if(stats.hotSources, [](const auto& hotspot) {
        return hotspot.source == "doc_svc/versioning";
    });
    CHECK((versioning == stats.hotSources.end()));

    fixture.appContext_.writeCoordinatorProvider = {};
    fixture.documentService_.reset();
}

TEST_CASE("DocumentService keeps identical content paths independently addressable",
          "[document][service][path-identity]") {
    DocumentFixture fixture;
    const auto original = fixture.testDir_ / "test1.txt";
    const auto alias = fixture.testDir_ / "other-worktree" / "test1.txt";
    std::filesystem::create_directories(alias.parent_path());
    std::filesystem::copy_file(original, alias);
    StoreDocumentRequest request;
    request.path = alias.string();
    request.metadata = {
        {"owner", "lane-owner"}, {"worktree", "other-worktree"}, {"branch", "lane"}};
    auto stored = fixture.documentService_->store(request);
    REQUIRE(stored);
    REQUIRE(stored.value().hash == fixture.testHash1_);

    SECTION("A path-scoped query resolves the second location without stealing the original") {
        ListDocumentsRequest query;
        query.pattern = alias.string();
        query.showMetadata = true;
        auto aliases = fixture.documentService_->list(query);
        REQUIRE(aliases);
        REQUIRE(aliases.value().documents.size() == 1);
        CHECK(aliases.value().documents.front().path == alias.generic_string());
        CHECK(aliases.value().documents.front().hash == fixture.testHash1_);
        CHECK(aliases.value().documents.front().metadata.at("worktree") == "other-worktree");
        query.pattern = original.string();
        auto originals = fixture.documentService_->list(query);
        REQUIRE(originals);
        REQUIRE(originals.value().documents.size() == 1);
        CHECK(originals.value().documents.front().metadata.at("owner") == "trace");
    }
    SECTION("Removing one path does not remove the shared blob or the other location") {
        int hashDeleteIntents = 0;
        DeleteByNameRequest remove;
        remove.name = original.string();
        remove.beforeDelete = [&](std::string_view) -> Result<void> {
            ++hashDeleteIntents;
            return {};
        };
        auto deleted = fixture.documentService_->deleteByName(remove);
        REQUIRE(deleted);
        CHECK(deleted.value().errors.empty());
        REQUIRE(deleted.value().deleted.size() == 1);
        CHECK(deleted.value().deleted.front().deleted);
        CHECK_FALSE(deleted.value().deleted.front().contentRemoved);
        CHECK(deleted.value().deleted.front().pathOnly);
        CHECK(hashDeleteIntents == 0);
        auto retained = fixture.contentStore_->exists(fixture.testHash1_);
        REQUIRE(retained);
        CHECK(retained.value());
        ListDocumentsRequest query;
        query.pattern = alias.string();
        auto aliases = fixture.documentService_->list(query);
        REQUIRE(aliases);
        REQUIRE(aliases.value().documents.size() == 1);
        CHECK(aliases.value().documents.front().path == alias.generic_string());

        // A retired canonical path must not fall back to its shared content row
        // and delete the remaining alias on a second attempt.
        auto repeated = fixture.documentService_->deleteByName(remove);
        if (repeated) {
            CHECK(repeated.value().deleted.empty());
        } else {
            CHECK(repeated.error().code == ErrorCode::NotFound);
        }
        CHECK(hashDeleteIntents == 0);
        auto remaining = fixture.documentService_->list(query);
        REQUIRE(remaining);
        CHECK(remaining.value().documents.size() == 1);
    }

    SECTION("An exact alias selector removes the alias rather than its canonical sibling") {
        DeleteByNameRequest remove;
        remove.name = alias.string();
        auto deleted = fixture.documentService_->deleteByName(remove);
        REQUIRE(deleted);
        CHECK(deleted.value().errors.empty());
        REQUIRE(deleted.value().deleted.size() == 1);
        CHECK_FALSE(deleted.value().deleted.front().contentRemoved);
        CHECK(deleted.value().deleted.front().pathOnly);
        auto retired = fixture.metadataRepo_->findDocumentByExactPath(alias.string());
        REQUIRE(retired);
        CHECK_FALSE(retired.value().has_value());
        ListDocumentsRequest query;
        query.pattern = original.string();
        auto remaining = fixture.documentService_->list(query);
        REQUIRE(remaining);
        REQUIRE(remaining.value().documents.size() == 1);
        CHECK(remaining.value().documents.front().path == original.generic_string());
    }

    SECTION("An explicit hash still stages and deletes corpus-wide metadata with keepRefs") {
        int hashDeleteIntents = 0;
        DeleteByNameRequest remove;
        remove.hash = fixture.testHash1_;
        remove.keepRefs = true;
        remove.beforeDelete = [&](std::string_view) -> Result<void> {
            ++hashDeleteIntents;
            return {};
        };
        auto deleted = fixture.documentService_->deleteByName(remove);
        REQUIRE(deleted);
        CHECK(deleted.value().errors.empty());
        CHECK(hashDeleteIntents == 1);
        REQUIRE(deleted.value().deleted.size() == 1);
        CHECK_FALSE(deleted.value().deleted.front().pathOnly);
        auto metadata = fixture.metadataRepo_->getDocumentByHash(fixture.testHash1_);
        REQUIRE(metadata);
        CHECK_FALSE(metadata.value().has_value());
        auto retained = fixture.contentStore_->exists(fixture.testHash1_);
        REQUIRE(retained);
        CHECK(retained.value());
    }

    SECTION("Path-only requests reject empty or mixed selectors even during dry-run") {
        for (int selector = 0; selector < 4; ++selector) {
            DeleteByNameRequest unlink;
            unlink.pathOnly = true;
            unlink.dryRun = true;
            if (selector != 0)
                unlink.name = original.string();
            if (selector == 1)
                unlink.hash = fixture.testHash1_;
            if (selector == 2)
                unlink.names = {alias.string()};
            if (selector == 3)
                unlink.pattern = "*.txt";
            auto rejected = fixture.documentService_->deleteByName(unlink);
            CHECK_FALSE(rejected);
            if (!rejected)
                CHECK(rejected.error().code == ErrorCode::InvalidArgument);
        }
    }

    SECTION("Path-only selectors never fall back to a different path with the same basename") {
        DeleteByNameRequest unlink;
        unlink.pathOnly = true;
        unlink.dryRun = true;
        unlink.name = (fixture.testDir_ / "absent" / "test1.txt").string();
        auto missing = fixture.documentService_->deleteByName(unlink);
        CHECK_FALSE(missing);
        if (!missing)
            CHECK(missing.error().code == ErrorCode::NotFound);
    }
}

TEST_CASE("DocumentService graph versions remain navigable after content reversion",
          "[document][service][versioning][graph-history]") {
    DocumentFixture fixture;
    auto kg = makeSqliteKnowledgeGraphStore(*fixture.pool_);
    REQUIRE(kg);
    fixture.documentService_.reset();
    fixture.appContext_.kgStore = std::shared_ptr<KnowledgeGraphStore>(std::move(kg).value());
    fixture.metadataRepo_->setKnowledgeGraphStore(fixture.appContext_.kgStore);
    fixture.documentService_ = makeDocumentService(fixture.appContext_);
    const auto path = fixture.testDir_ / "history.txt";
    std::vector<std::string> hashes;
    for (int revision = 1; revision <= 3; ++revision) {
        std::ofstream(path) << (revision == 2 ? "version two\n" : "version one\n");
        StoreDocumentRequest request;
        request.path = path.string();
        request.snapshotId = "correctness-snapshot-" + std::to_string(revision);
        auto stored = fixture.documentService_->store(request);
        REQUIRE(stored);
        hashes.push_back(stored.value().hash);
    }
    REQUIRE(hashes.front() == hashes.back());
    REQUIRE(hashes[0] != hashes[1]);
    auto graph = makeGraphQueryService(fixture.appContext_.kgStore, fixture.metadataRepo_);
    REQUIRE(graph);
    GraphQueryRequest query;
    query.documentName = path.string();
    query.relationFilters = {GraphRelationType::PathVersion};
    query.maxDepth = 2;
    auto response = graph->query(query);
    REQUIRE(response);
    CHECK(response.value().originNode.node.nodeKey == "path:logical:" + path.generic_string());
    CHECK_FALSE(response.value().originNode.snapshotId.has_value());
    CHECK(response.value().originNode.normalizedPath == path.generic_string());
    std::set<std::string> visibleHashes;
    for (const auto& node : response.value().allConnectedNodes) {
        if (node.nodeMetadata.node.nodeKey.starts_with("blob:"))
            visibleHashes.insert(node.nodeMetadata.node.nodeKey.substr(5));
    }
    CHECK(visibleHashes == std::set<std::string>{hashes[0], hashes[1]});
    auto history = graph->getPathHistory({.path = path.string()});
    REQUIRE(history);
    CHECK(history.value().history.size() == 3);
    // History is keyed by the normalized path, so another spelling of it (backslashes on
    // Windows, a ./ segment anywhere) finds the same history.
    auto respelled =
        graph->getPathHistory({.path = (fixture.testDir_ / "." / "history.txt").string()});
    REQUIRE(respelled);
    CHECK(respelled.value().history.size() == 3);
    auto head = fixture.metadataRepo_->findDocumentByExactPath(path.string());
    REQUIRE(head);
    REQUIRE(head.value());
    CHECK(head.value()->sha256Hash == hashes.back());

    // Incremental repository cleanup retires a location, including a sole
    // location, without treating its immutable content/history as garbage.
    int hashDeleteIntents = 0;
    DeleteByNameRequest unlink;
    unlink.name = path.string();
    unlink.pathOnly = true;
    unlink.beforeDelete = [&](std::string_view) -> Result<void> {
        ++hashDeleteIntents;
        return {};
    };
    auto removed = fixture.documentService_->deleteByName(unlink);
    REQUIRE(removed);
    REQUIRE(removed.value().errors.empty());
    REQUIRE(removed.value().deleted.size() == 1);
    CHECK_FALSE(removed.value().deleted.front().contentRemoved);
    CHECK(removed.value().deleted.front().pathOnly);
    CHECK(hashDeleteIntents == 0);
    auto retired = fixture.metadataRepo_->findDocumentByExactPath(path.string());
    REQUIRE(retired);
    CHECK_FALSE(retired.value().has_value());
    auto contentRecord = fixture.metadataRepo_->getDocumentByHash(hashes.back());
    REQUIRE(contentRecord);
    CHECK(contentRecord.value().has_value());
    ListDocumentsRequest listing;
    listing.pattern = path.string();
    auto listed = fixture.documentService_->list(listing);
    REQUIRE(listed);
    CHECK(listed.value().documents.empty());
    auto retainedHistory = graph->getPathHistory({.path = path.string()});
    REQUIRE(retainedHistory);
    CHECK(retainedHistory.value().history.size() == 3);
    for (const auto& hash : {hashes[0], hashes[1]}) {
        auto present = fixture.contentStore_->exists(hash);
        REQUIRE(present);
        CHECK(present.value());
    }
}

TEST_CASE("DocumentService re-ingest of unchanged content adds no graph versions",
          "[document][service][versioning][graph-history]") {
    DocumentFixture fixture;
    auto kg = makeSqliteKnowledgeGraphStore(*fixture.pool_);
    REQUIRE(kg);
    fixture.documentService_.reset();
    fixture.appContext_.kgStore = std::shared_ptr<KnowledgeGraphStore>(std::move(kg).value());
    fixture.metadataRepo_->setKnowledgeGraphStore(fixture.appContext_.kgStore);
    fixture.documentService_ = makeDocumentService(fixture.appContext_);
    auto& kgStore = *fixture.appContext_.kgStore;
    const auto path = fixture.testDir_ / "stable.txt";

    const auto storeRevision = [&](const std::string& content, const std::string& snapshot) {
        std::ofstream(path) << content;
        StoreDocumentRequest request;
        request.path = path.string();
        request.snapshotId = snapshot;
        auto stored = fixture.documentService_->store(request);
        REQUIRE(stored);
        return stored.value().hash;
    };
    const auto pathNodes = [&]() {
        auto count = kgStore.countNodesByType("path");
        REQUIRE(count);
        return count.value();
    };
    const auto relationCount = [&](std::string_view relation) {
        auto counts = kgStore.getRelationTypeCounts();
        REQUIRE(counts);
        for (const auto& [name, count] : counts.value()) {
            if (name == relation) {
                return count;
            }
        }
        return std::size_t{0};
    };

    const auto first = storeRevision("stable content\n", "reingest-1");
    // One logical and one snapshot path node, one version edge pair.
    CHECK(pathNodes() == 2);
    CHECK(relationCount("path_version") == 1);
    CHECK(relationCount("has_version") == 1);

    // Unchanged content under new snapshots: no new path nodes or version edges.
    CHECK(storeRevision("stable content\n", "reingest-2") == first);
    CHECK(storeRevision("stable content\n", "reingest-3") == first);
    CHECK(pathNodes() == 2);
    CHECK(relationCount("path_version") == 1);
    CHECK(relationCount("has_version") == 1);

    // Changed content records a new version.
    CHECK(storeRevision("changed content\n", "reingest-4") != first);
    CHECK(pathNodes() == 3);
    CHECK(relationCount("path_version") == 2);
    CHECK(relationCount("has_version") == 2);

    auto graph = makeGraphQueryService(fixture.appContext_.kgStore, fixture.metadataRepo_);
    REQUIRE(graph);
    auto history = graph->getPathHistory({.path = path.string()});
    REQUIRE(history);
    CHECK(history.value().history.size() == 2);
}

TEST_CASE("DocumentService - Listing", "[document][service][listing]") {
    DocumentFixture fixture;

    SECTION("List all documents") {
        ListDocumentsRequest request;
        request.limit = 100;

        auto result = fixture.documentService_->list(request);

        REQUIRE(result);
        CHECK((result.value().documents.size() >= 2));
    }

    SECTION("List with limit") {
        ListDocumentsRequest request;
        request.limit = 1;

        auto result = fixture.documentService_->list(request);

        REQUIRE(result);
        CHECK((result.value().documents.size() == 1));
    }

    SECTION("List safely bounds extreme snippet lengths") {
        ListDocumentsRequest request;
        request.limit = 1;
        request.showSnippets = true;
        request.snippetLength = std::numeric_limits<int>::max();

        auto result = fixture.documentService_->list(request);

        REQUIRE(result);
        REQUIRE((result.value().documents.size() == 1));
        REQUIRE(result.value().documents.front().snippet.has_value());
        CHECK((result.value().documents.front().snippet->size() <= 8192));
    }

    SECTION("List with offset") {
        ListDocumentsRequest request;
        request.limit = 100;
        request.offset = 1;

        auto result = fixture.documentService_->list(request);

        REQUIRE(result);
        CHECK((result.value().documents.size() >= 1));
    }

    SECTION("Fallback listing clamps negative offsets to zero") {
        ListDocumentsRequest zeroOffsetRequest;
        zeroOffsetRequest.pattern = "*test*md";
        zeroOffsetRequest.limit = 100;
        zeroOffsetRequest.offset = 0;
        auto zeroOffsetResult = fixture.documentService_->list(zeroOffsetRequest);
        REQUIRE(zeroOffsetResult);
        REQUIRE_FALSE(zeroOffsetResult.value().documents.empty());

        auto negativeOffsetRequest = zeroOffsetRequest;
        negativeOffsetRequest.offset = -1;
        auto negativeOffsetResult = fixture.documentService_->list(negativeOffsetRequest);

        REQUIRE(negativeOffsetResult);
        REQUIRE((negativeOffsetResult.value().documents.size() ==
                 zeroOffsetResult.value().documents.size()));
        for (std::size_t index = 0; index < zeroOffsetResult.value().documents.size(); ++index) {
            CHECK((negativeOffsetResult.value().documents[index].hash ==
                   zeroOffsetResult.value().documents[index].hash));
        }
    }

    SECTION("List bare directory returns descendants") {
        namespace fs = std::filesystem;
        auto normalizedPathString = [](const fs::path& path) {
            std::error_code ec;
            auto resolved = fs::weakly_canonical(path, ec);
            if (ec) {
                resolved = path.lexically_normal();
            }
            auto normalized = resolved.generic_string();
#ifdef _WIN32
            std::transform(normalized.begin(), normalized.end(), normalized.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
#endif
            return normalized;
        };

        fs::create_directories(fixture.testDir_ / "nested" / "deep");
        std::ofstream(fixture.testDir_ / "nested" / "deep" / "descendant.txt")
            << "descendant content";

        StoreDocumentRequest nestedReq;
        nestedReq.path = (fixture.testDir_ / "nested" / "deep" / "descendant.txt").string();
        nestedReq.tags = {"nested"};
        auto nestedStore = fixture.documentService_->store(nestedReq);
        REQUIRE(nestedStore);

        const auto expectedPath =
            normalizedPathString(fixture.testDir_ / "nested" / "deep" / "descendant.txt");

        ListDocumentsRequest request;
        request.pattern = (fixture.testDir_ / "nested").string();
        request.limit = 100;

        auto result = fixture.documentService_->list(request);

        REQUIRE(result);
        bool foundDescendant = false;
        for (const auto& doc : result.value().documents) {
            if (normalizedPathString(doc.path) == expectedPath) {
                foundDescendant = true;
                break;
            }
        }
        CHECK(foundDescendant);
    }

    SECTION("List with tag filter") {
        ListDocumentsRequest request;
        request.limit = 100;
        request.tags = {"markdown"};

        auto result = fixture.documentService_->list(request);

        REQUIRE(result);

        bool foundMarkdown = false;
        for (const auto& doc : result.value().documents) {
            if (std::find(doc.tags.begin(), doc.tags.end(), "markdown") != doc.tags.end()) {
                foundMarkdown = true;
                break;
            }
        }
        CHECK(foundMarkdown);
    }

    SECTION("List with all metadata filters") {
        ListDocumentsRequest request;
        request.limit = 100;
        request.metadataFilters = {{"source", "note"}, {"task", "alpha"}};

        auto result = fixture.documentService_->list(request);

        REQUIRE(result);
        REQUIRE((result.value().documents.size() == 1));
        CHECK((result.value().documents.front().hash == fixture.testHash1_));
    }

    SECTION("List with contradictory metadata filters") {
        ListDocumentsRequest request;
        request.limit = 100;
        request.metadataFilters = {{"source", "code"}, {"task", "alpha"}};

        auto result = fixture.documentService_->list(request);

        REQUIRE(result);
        CHECK(result.value().documents.empty());
    }

    SECTION("List with any metadata filter") {
        ListDocumentsRequest request;
        request.limit = 100;
        request.metadataFilters = {{"source", "code"}, {"task", "alpha"}};
        request.matchAllMetadata = false;

        auto result = fixture.documentService_->list(request);

        REQUIRE(result);
        REQUIRE((result.value().documents.size() == 2));
        CHECK(std::ranges::any_of(result.value().documents,
                                  [&](const auto& doc) { return doc.hash == fixture.testHash1_; }));
        CHECK(std::ranges::any_of(result.value().documents,
                                  [&](const auto& doc) { return doc.hash == fixture.testHash2_; }));
    }

    SECTION("List keeps session filter mandatory with any metadata filter") {
        ListDocumentsRequest request;
        request.limit = 100;
        request.sessionId = "session-a";
        request.metadataFilters = {{"source", "code"}, {"task", "alpha"}};
        request.matchAllMetadata = false;

        auto result = fixture.documentService_->list(request);

        REQUIRE(result);
        REQUIRE((result.value().documents.size() == 1));
        CHECK((result.value().documents.front().hash == fixture.testHash1_));
    }

    SECTION("List keeps collection filter mandatory with any metadata filter") {
        auto colFileA = fixture.testDir_ / "col_a_alpha.txt";
        auto colFileB = fixture.testDir_ / "col_b_beta.txt";
        auto colFileA2 = fixture.testDir_ / "col_a_gamma.txt";
        std::ofstream(colFileA) << "collection a alpha content";
        std::ofstream(colFileB) << "collection b beta content";
        std::ofstream(colFileA2) << "collection a gamma content";

        StoreDocumentRequest reqA;
        reqA.path = colFileA.string();
        reqA.collection = "col-alpha";
        reqA.metadata = {{"kind", "spec"}, {"priority", "p1"}};
        auto resA = fixture.documentService_->store(reqA);
        REQUIRE(resA);

        StoreDocumentRequest reqB;
        reqB.path = colFileB.string();
        reqB.collection = "col-beta";
        reqB.metadata = {{"kind", "spec"}, {"priority", "p2"}};
        auto resB = fixture.documentService_->store(reqB);
        REQUIRE(resB);

        StoreDocumentRequest reqA2;
        reqA2.path = colFileA2.string();
        reqA2.collection = "col-alpha";
        reqA2.metadata = {{"kind", "other"}, {"priority", "p3"}};
        auto resA2 = fixture.documentService_->store(reqA2);
        REQUIRE(resA2);

        // Standard query path: collection MUST stay ANDed even with matchAllMetadata=false.
        ListDocumentsRequest listReq;
        listReq.limit = 100;
        listReq.collection = "col-alpha";
        listReq.metadataFilters = {{"kind", "spec"}, {"priority", "p2"}};
        listReq.matchAllMetadata = false;

        auto listRes = fixture.documentService_->list(listReq);
        REQUIRE(listRes);
        REQUIRE((listRes.value().documents.size() == 1));
        CHECK((listRes.value().documents.front().hash == resA.value().hash));

        // Fallback glob pattern path: collection MUST also stay ANDed.
        listReq.pattern = "*col_*txt";
        auto fallbackRes = fixture.documentService_->list(listReq);
        REQUIRE(fallbackRes);
        REQUIRE((fallbackRes.value().documents.size() == 1));
        CHECK((fallbackRes.value().documents.front().hash == resA.value().hash));
    }

    SECTION("List applies metadata filters before pagination") {
        ListDocumentsRequest request;
        request.limit = 1;
        request.metadataFilters = {{"task", "alpha"}};

        auto result = fixture.documentService_->list(request);

        REQUIRE(result);
        REQUIRE((result.value().documents.size() == 1));
        CHECK((result.value().documents.front().hash == fixture.testHash1_));
    }

    SECTION("List with type filter") {
        ListDocumentsRequest request;
        request.limit = 100;
        request.type = "text";

        auto result = fixture.documentService_->list(request);

        REQUIRE(result);
    }

    SECTION("List with executable type filter") {
        ListDocumentsRequest request;
        request.limit = 100;
        request.type = "executable";

        auto result = fixture.documentService_->list(request);

        REQUIRE(result);
        REQUIRE_FALSE(result.value().documents.empty());

        bool foundSharedObject = false;
        for (const auto& doc : result.value().documents) {
            CHECK((doc.fileType == "executable"));
            if (doc.fileName == "libsample.so") {
                foundSharedObject = true;
                CHECK((doc.mimeType == "application/x-sharedlib"));
            }
        }
        CHECK(foundSharedObject);
    }

    SECTION("Recent count caps the fast SQL list path independently of limit") {
        ListDocumentsRequest request;
        request.limit = 100;
        request.recent = 1;
        auto result = fixture.documentService_->list(request);
        REQUIRE(result);
        CHECK(result.value().documents.size() == 1);
    }

    SECTION("Basename glob is not interpreted as a directory prefix") {
        ListDocumentsRequest request;
        request.pattern = "*test2*";
        request.limit = 1;
        auto result = fixture.documentService_->list(request);
        REQUIRE(result);
        REQUIRE(result.value().documents.size() == 1);
        CHECK(result.value().documents.front().hash == fixture.testHash2_);
    }

    SECTION("Exact basename matches without an absolute path") {
        ListDocumentsRequest request;
        request.pattern = "test1.txt";
        auto result = fixture.documentService_->list(request);
        REQUIRE(result);
        REQUIRE(result.value().documents.size() == 1);
        CHECK(result.value().documents.front().hash == fixture.testHash1_);
    }

    SECTION("Prefix basename glob matches before pagination") {
        ListDocumentsRequest request;
        request.pattern = "test*.txt";
        request.limit = 1;
        auto result = fixture.documentService_->list(request);
        REQUIRE(result);
        REQUIRE(result.value().documents.size() == 1);
        CHECK(result.value().documents.front().hash == fixture.testHash1_);
    }

    SECTION("Basename glob treats SQL wildcard characters literally") {
        for (const auto& name : {"literal_one.txt", "literalXone.txt"}) {
            const auto path = fixture.testDir_ / name;
            std::ofstream{path} << "content for " << name;
            StoreDocumentRequest store;
            store.path = path.string();
            REQUIRE(fixture.documentService_->store(store));
        }
        ListDocumentsRequest request;
        request.pattern = "literal_*.txt";
        auto result = fixture.documentService_->list(request);
        REQUIRE(result);
        REQUIRE(result.value().documents.size() == 1);
        CHECK(result.value().documents.front().fileName == "literal_one.txt");
    }

    SECTION("List recent documents") {
        ListDocumentsRequest request;
        request.limit = 5;
        request.recent = 5;

        auto result = fixture.documentService_->list(request);

        REQUIRE(result);
        CHECK((result.value().documents.size() >= 2));
    }
}

TEST_CASE("DocumentService - Listing applies time filters", "[document][service][listing]") {
    // `yams list --since 1h` returned every document: the request carried the filters and
    // the service never looked at them.
    DocumentFixture fixture;
    ListDocumentsRequest everything;
    everything.limit = 100;
    auto all = fixture.documentService_->list(everything);
    REQUIRE(all);
    REQUIRE(all.value().documents.size() >= 2);

    const auto countFor = [&](const ListDocumentsRequest& request) {
        auto listed = fixture.documentService_->list(request);
        REQUIRE(listed);
        return listed.value().documents.size();
    };
    const auto total = all.value().documents.size();
    // Every fixture document was created, modified and indexed between these two.
    const std::string longAgo = "2000-01-01T00:00:00Z";
    const std::string farAhead = "2100-01-01T00:00:00Z";

    SECTION("since keeps only what changed after the cutoff") {
        auto request = everything;
        request.since = farAhead;
        CHECK(countFor(request) == 0);
        request.since = longAgo;
        CHECK(countFor(request) == total);
    }
    SECTION("before filters keep only what is older") {
        for (auto field :
             {&ListDocumentsRequest::indexedBefore, &ListDocumentsRequest::modifiedBefore,
              &ListDocumentsRequest::createdBefore}) {
            auto request = everything;
            request.*field = longAgo;
            CHECK(countFor(request) == 0);
            request.*field = farAhead;
            CHECK(countFor(request) == total);
        }
    }
    SECTION("after filters keep only what is newer") {
        for (auto field :
             {&ListDocumentsRequest::indexedAfter, &ListDocumentsRequest::modifiedAfter,
              &ListDocumentsRequest::createdAfter}) {
            auto request = everything;
            request.*field = farAhead;
            CHECK(countFor(request) == 0);
            request.*field = longAgo;
            CHECK(countFor(request) == total);
        }
    }
    SECTION("relative times are understood") {
        auto request = everything;
        request.since = "1h";
        CHECK(countFor(request) == total);
    }
    SECTION("a time that cannot be read is an error, not an unfiltered list") {
        auto request = everything;
        request.since = "the day before never";
        auto listed = fixture.documentService_->list(request);
        REQUIRE_FALSE(listed);
        CHECK(listed.error().code == ErrorCode::InvalidArgument);
    }
}

TEST_CASE("DocumentService - Listing stops when the host cancels",
          "[document][service][listing][cancellation]") {
    DocumentFixture fixture;
    auto cancelled = std::make_shared<std::atomic<bool>>(true);
    auto ctx = fixture.appContext_;
    ctx.cancellationSignal = cancelled;
    auto service = makeDocumentService(ctx);

    ListDocumentsRequest request;
    request.limit = 100;
    request.showSnippets = true;
    request.snippetLength = 40;

    auto result = service->list(request);
    REQUIRE_FALSE(result);
    CHECK((result.error().code == ErrorCode::OperationCancelled));

    // The signal is read live, so clearing it lets the same service list again.
    cancelled->store(false);
    auto resumed = service->list(request);
    REQUIRE(resumed);
    CHECK_FALSE(resumed.value().documents.empty());
}

TEST_CASE("DocumentService - Listing sorts by size and hash and honors changes",
          "[document][service][listing][sort]") {
    DocumentFixture fixture;

    auto storeNamed = [&](const std::string& filename, const std::string& content) {
        const auto path = fixture.testDir_ / filename;
        std::ofstream{path} << content;
        StoreDocumentRequest req;
        req.path = path.string();
        auto res = fixture.documentService_->store(req);
        REQUIRE(res);
        return res.value().hash;
    };

    storeNamed("sort_small.txt", "12345");
    storeNamed("sort_medium.txt", std::string(64, 'm'));
    storeNamed("sort_large.txt", std::string(256, 'L'));

    SECTION("sort by size descending and ascending") {
        ListDocumentsRequest req;
        req.pattern = "sort_*.txt";
        req.sortBy = "size";
        req.sortOrder = "desc";
        auto descRes = fixture.documentService_->list(req);
        REQUIRE(descRes);
        REQUIRE(descRes.value().documents.size() == 3);
        CHECK(descRes.value().documents[0].size >= descRes.value().documents[1].size);
        CHECK(descRes.value().documents[1].size >= descRes.value().documents[2].size);
        CHECK(descRes.value().documents[0].fileName == "sort_large.txt");
        CHECK(descRes.value().documents[2].fileName == "sort_small.txt");

        req.reverse = true;
        auto ascRes = fixture.documentService_->list(req);
        REQUIRE(ascRes);
        REQUIRE(ascRes.value().documents.size() == 3);
        CHECK(ascRes.value().documents[0].fileName == "sort_small.txt");
        CHECK(ascRes.value().documents[2].fileName == "sort_large.txt");
    }

    SECTION("sort by hash ascending and descending") {
        ListDocumentsRequest req;
        req.pattern = "sort_*.txt";
        req.sortBy = "hash";
        req.sortOrder = "asc";
        auto ascRes = fixture.documentService_->list(req);
        REQUIRE(ascRes);
        REQUIRE(ascRes.value().documents.size() == 3);
        CHECK(ascRes.value().documents[0].hash <= ascRes.value().documents[1].hash);
        CHECK(ascRes.value().documents[1].hash <= ascRes.value().documents[2].hash);

        req.reverse = true;
        auto descRes = fixture.documentService_->list(req);
        REQUIRE(descRes);
        REQUIRE(descRes.value().documents.size() == 3);
        CHECK(descRes.value().documents[0].hash >= descRes.value().documents[1].hash);
        CHECK(descRes.value().documents[1].hash >= descRes.value().documents[2].hash);
    }

    SECTION("changes flag applies changeWindow cutoff") {
        ListDocumentsRequest req;
        req.pattern = "sort_*.txt";
        req.changes = true;
        req.changeWindow = "1h";
        auto res = fixture.documentService_->list(req);
        REQUIRE(res);
        CHECK(res.value().documents.size() == 3);

        req.changeWindow = "not-a-valid-window";
        auto bad = fixture.documentService_->list(req);
        REQUIRE_FALSE(bad);
        CHECK(bad.error().code == ErrorCode::InvalidArgument);
    }
}

TEST_CASE("DocumentService - Retrieval", "[document][service][retrieval]") {
    DocumentFixture fixture;

    SECTION("Metadata lookup failures are not reported as missing documents") {
        fixture.pool_->shutdown();
        auto metadataResult = fixture.metadataRepo_->getDocumentByHash(fixture.testHash1_);
        REQUIRE_FALSE(metadataResult);
        RetrieveDocumentRequest request;
        request.hash = fixture.testHash1_;
        auto result = fixture.documentService_->retrieve(request);
        REQUIRE_FALSE(result);
        CHECK(result.error().code == metadataResult.error().code);
        CHECK(result.error().message == metadataResult.error().message);
        CHECK(result.error().code != ErrorCode::NotFound);
    }

    SECTION("Retrieve document by hash") {
        REQUIRE_FALSE(fixture.testHash1_.empty());

        RetrieveDocumentRequest request;
        request.hash = fixture.testHash1_;

        auto result = fixture.documentService_->retrieve(request);

        REQUIRE(result);
        REQUIRE(result.value().document.has_value());
        const auto& document = *result.value().document;
        CHECK(document.hash == fixture.testHash1_);
        CHECK(document.name == "test1.txt");
        CHECK(document.fileName == "test1.txt");
        CHECK(document.fileType == "text");
        CHECK(document.created > 0);
        CHECK(document.modified > 0);
        CHECK(document.indexed > 0);
        CHECK(document.metadata.at("owner") == "trace");
        CHECK(document.metadata.at("task") == "alpha");
        CHECK(document.metadata.at("source") == "note");
    }

    SECTION("Retrieve with compressed content and metadata") {
        REQUIRE_FALSE(fixture.testHash1_.empty());

        RetrieveDocumentRequest request;
        request.hash = fixture.testHash1_;
        request.includeContent = true;

        auto result = fixture.documentService_->retrieve(request);

        REQUIRE(result);
        REQUIRE(result.value().document.has_value());
        CHECK((result.value().document->hash == fixture.testHash1_));
        CHECK(result.value().document->content.has_value());
    }

    SECTION("Retrieve document by name") {
        RetrieveDocumentRequest request;
        request.name = (fixture.testDir_ / "test1.txt").string();

        auto result = fixture.documentService_->retrieve(request);

        REQUIRE(result);
        REQUIRE(result.value().document.has_value());
        CHECK_FALSE(result.value().document->hash.empty());
    }

    SECTION("Retrieve non-existent document") {
        RetrieveDocumentRequest request;
        request.hash = "nonexistent_hash_12345";

        auto result = fixture.documentService_->retrieve(request);

        CHECK_FALSE(result);
    }
}

TEST_CASE("DocumentService graph lookup matches doc node traversal",
          "[document][service][retrieval][graph]") {
    // Issue #280: `yams graph <hash>` and `--name` resolved the document but reported no graph,
    // while `--node-key doc:<hash>` listed its semantic neighbours.
    DocumentFixture fixture;

    auto kgStoreRes = yams::metadata::makeSqliteKnowledgeGraphStore(*fixture.pool_);
    REQUIRE(kgStoreRes);
    std::shared_ptr<KnowledgeGraphStore> kgStore = std::move(kgStoreRes.value());

    auto doc1 = fixture.metadataRepo_->getDocumentByHash(fixture.testHash1_);
    REQUIRE(doc1);
    REQUIRE(doc1.value().has_value());
    const auto path1 = doc1.value()->filePath;

    auto upsert = [&](const std::string& key, const std::string& label, const std::string& type) {
        KGNode node;
        node.nodeKey = key;
        node.label = label;
        node.type = type;
        auto id = kgStore->upsertNode(node);
        REQUIRE(id);
        return id.value();
    };
    auto addEdge = [&](std::int64_t src, std::int64_t dst, const std::string& relation) {
        KGEdge edge;
        edge.srcNodeId = src;
        edge.dstNodeId = dst;
        edge.relation = relation;
        REQUIRE(kgStore->addEdge(edge));
    };

    // Shape the ingest pipeline writes: blob -has_version-> doc, doc -semantic_neighbor-> doc.
    const auto blob1 = upsert("blob:" + fixture.testHash1_, fixture.testHash1_, "blob");
    const auto docNode1 = upsert("doc:" + fixture.testHash1_, path1, "document");
    const auto docNode2 = upsert("doc:" + fixture.testHash2_, "test2.md", "document");
    addEdge(blob1, docNode1, "has_version");
    addEdge(docNode1, docNode2, "semantic_neighbor");

    fixture.appContext_.kgStore = kgStore;
    fixture.appContext_.graphQueryService = makeGraphQueryService(kgStore, fixture.metadataRepo_);
    REQUIRE(fixture.appContext_.graphQueryService);
    auto service = makeDocumentService(fixture.appContext_);

    // Control: traverse the doc node directly, as `yams graph --node-key doc:<hash>` does.
    GraphQueryRequest traversal;
    traversal.nodeId = docNode1;
    traversal.maxDepth = 1;
    auto traversed = fixture.appContext_.graphQueryService->query(traversal);
    REQUIRE(traversed);
    std::set<std::string> traversedHashes;
    for (const auto& node : traversed.value().allConnectedNodes) {
        if (node.nodeMetadata.node.nodeKey.starts_with("doc:")) {
            traversedHashes.insert(node.nodeMetadata.node.nodeKey.substr(4));
        }
    }
    REQUIRE(traversedHashes == std::set<std::string>{fixture.testHash2_});

    auto checkLookup = [&](RetrieveDocumentRequest request) {
        request.metadataOnly = true;
        request.graph = true;
        request.depth = 1;
        auto result = service->retrieve(request);
        REQUIRE(result);
        CHECK(result.value().graphEnabled);
        std::set<std::string> relatedHashes;
        for (const auto& rel : result.value().related) {
            relatedHashes.insert(rel.hash);
            CHECK(rel.relationship.value_or("") == "semantic_neighbor");
            CHECK(rel.distance == 1);
        }
        CHECK(relatedHashes == traversedHashes);
    };

    SECTION("by hash") {
        RetrieveDocumentRequest request;
        request.hash = fixture.testHash1_;
        checkLookup(request);
    }

    SECTION("by name") {
        RetrieveDocumentRequest request;
        request.name = path1;
        checkLookup(request);
    }
}

TEST_CASE("DocumentService graph lookup surfaces custom typed document edges",
          "[document][service][retrieval][graph]") {
    DocumentFixture fixture;

    auto kgStoreRes = yams::metadata::makeSqliteKnowledgeGraphStore(*fixture.pool_);
    REQUIRE(kgStoreRes);
    std::shared_ptr<KnowledgeGraphStore> kgStore = std::move(kgStoreRes.value());

    metadata::DocumentQueryOptions binaryQuery;
    binaryQuery.fileName = "libsample.so";
    auto binaryDocs = fixture.metadataRepo_->queryDocuments(binaryQuery);
    REQUIRE(binaryDocs);
    REQUIRE(binaryDocs.value().size() == 1);
    const auto hash3 = binaryDocs.value().front().sha256Hash;

    auto upsert = [&](const std::string& key, const std::string& label, const std::string& type) {
        KGNode node;
        node.nodeKey = key;
        node.label = label;
        node.type = type;
        auto id = kgStore->upsertNode(node);
        REQUIRE(id);
        return id.value();
    };
    auto addEdge = [&](std::int64_t src, std::int64_t dst, const std::string& relation) {
        KGEdge edge;
        edge.srcNodeId = src;
        edge.dstNodeId = dst;
        edge.relation = relation;
        REQUIRE(kgStore->addEdge(edge));
    };

    const auto docNode1 = upsert("doc:" + fixture.testHash1_, "test1.txt", "document");
    const auto docNode2 = upsert("doc:" + fixture.testHash2_, "test2.md", "document");
    const auto docNode3 = upsert("doc:" + hash3, "libsample.so", "document");
    const auto tagNode = upsert("tag:noise", "noise", "tag");
    const auto blobNode1 = upsert("blob:" + fixture.testHash1_, fixture.testHash1_, "blob");

    addEdge(docNode1, docNode2, "supports");
    addEdge(docNode2, docNode3, "contradicts");
    addEdge(docNode1, tagNode, "has_tag");
    addEdge(docNode1, blobNode1, "has_blob");

    fixture.appContext_.kgStore = kgStore;
    fixture.appContext_.graphQueryService = makeGraphQueryService(kgStore, fixture.metadataRepo_);
    REQUIRE(fixture.appContext_.graphQueryService);
    auto service = makeDocumentService(fixture.appContext_);

    RetrieveDocumentRequest request;
    request.hash = fixture.testHash1_;
    request.metadataOnly = true;
    request.graph = true;
    request.depth = 2;

    auto result = service->retrieve(request);
    REQUIRE(result);
    REQUIRE(result.value().graphEnabled);
    REQUIRE(result.value().related.size() == 2);

    std::map<std::string, std::pair<std::string, int>> byHash;
    for (const auto& rel : result.value().related) {
        byHash[rel.hash] = {rel.relationship.value_or(""), rel.distance};
    }
    REQUIRE(byHash.count(fixture.testHash2_) == 1);
    CHECK(byHash[fixture.testHash2_].first == "supports");
    CHECK(byHash[fixture.testHash2_].second == 1);

    REQUIRE(byHash.count(hash3) == 1);
    CHECK(byHash[hash3].first == "contradicts");
    CHECK(byHash[hash3].second == 2);
}

TEST_CASE("DocumentService graph lookup caps related documents at graphLimit",
          "[document][service][retrieval][graph]") {
    // #280 follow-up: `yams graph --limit` did not reach the lookup, which kept up to 100 graph
    // nodes and 20 same-directory documents.
    DocumentFixture fixture;

    auto lookup = [&](std::size_t graphLimit) {
        RetrieveDocumentRequest request;
        request.hash = fixture.testHash1_;
        request.metadataOnly = true;
        request.graph = true;
        request.depth = 1;
        request.graphLimit = graphLimit;
        auto result = fixture.documentService_->retrieve(request);
        REQUIRE(result);
        return result.value().related;
    };

    SECTION("same-directory fallback") {
        // test2.md and libsample.so share test1.txt's directory and no graph edges exist.
        auto all = lookup(0);
        REQUIRE(all.size() == 2);
        for (const auto& rel : all) {
            CHECK(rel.relationship.value_or("") == "same_directory");
        }
        auto capped = lookup(1);
        REQUIRE(capped.size() == 1);
        CHECK(capped.front().relationship.value_or("") == "same_directory");
    }

    SECTION("graph neighbours") {
        auto kgStoreRes = yams::metadata::makeSqliteKnowledgeGraphStore(*fixture.pool_);
        REQUIRE(kgStoreRes);
        std::shared_ptr<KnowledgeGraphStore> kgStore = std::move(kgStoreRes.value());

        metadata::DocumentQueryOptions binaryQuery;
        binaryQuery.fileName = "libsample.so";
        auto binaryDocs = fixture.metadataRepo_->queryDocuments(binaryQuery);
        REQUIRE(binaryDocs);
        REQUIRE(binaryDocs.value().size() == 1);
        const auto hash3 = binaryDocs.value().front().sha256Hash;

        auto upsertDoc = [&](const std::string& hash) {
            KGNode node;
            node.nodeKey = "doc:" + hash;
            node.label = hash;
            node.type = "document";
            auto id = kgStore->upsertNode(node);
            REQUIRE(id);
            return id.value();
        };
        const auto doc1 = upsertDoc(fixture.testHash1_);
        for (const auto& hash : {fixture.testHash2_, hash3}) {
            KGEdge edge;
            edge.srcNodeId = doc1;
            edge.dstNodeId = upsertDoc(hash);
            edge.relation = "semantic_neighbor";
            REQUIRE(kgStore->addEdge(edge));
        }

        fixture.appContext_.kgStore = kgStore;
        fixture.appContext_.graphQueryService =
            makeGraphQueryService(kgStore, fixture.metadataRepo_);
        fixture.documentService_ = makeDocumentService(fixture.appContext_);

        auto all = lookup(0);
        REQUIRE(all.size() == 2);
        auto capped = lookup(1);
        REQUIRE(capped.size() == 1);
        CHECK(capped.front().relationship.value_or("") == "semantic_neighbor");
        CHECK(capped.front().hash == all.front().hash);
        CHECK(lookup(5).size() == 2);
    }
}

TEST_CASE("DocumentService - Name Resolution", "[document][service][resolve]") {
    DocumentFixture fixture;

    SECTION("Resolve name to hash via tree lookup") {
        auto path = (fixture.testDir_ / "test1.txt").string();

        RetrieveDocumentRequest request;
        request.name = path;

        auto result = fixture.documentService_->retrieve(request);

        REQUIRE(result);
        REQUIRE(result.value().document.has_value());
        CHECK_FALSE(result.value().document->hash.empty());
    }

    SECTION("Resolve by hash directly") {
        REQUIRE_FALSE(fixture.testHash1_.empty());

        RetrieveDocumentRequest request;
        request.hash = fixture.testHash1_;

        auto result = fixture.documentService_->retrieve(request);

        REQUIRE(result);
        REQUIRE(result.value().document.has_value());
        CHECK((result.value().document->hash == fixture.testHash1_));
    }

    SECTION("Resolve path suffix") {
        RetrieveDocumentRequest request;
        request.name = "test1.txt";

        auto result = fixture.documentService_->retrieve(request);

        REQUIRE(result);
        REQUIRE(result.value().document.has_value());
        CHECK_FALSE(result.value().document->hash.empty());
    }

    SECTION("Resolve not found") {
        RetrieveDocumentRequest request;
        request.name = "nonexistent_file.txt";

        auto result = fixture.documentService_->retrieve(request);

        CHECK_FALSE(result);
    }

    SECTION("Resolve with normalized path separators") {
        auto pathWithMixedSeparators = fixture.testDir_.string() + "/test1.txt";

        RetrieveDocumentRequest request;
        request.name = pathWithMixedSeparators;

        auto result = fixture.documentService_->retrieve(request);

        REQUIRE(result);
        REQUIRE(result.value().document.has_value());
    }

    SECTION("Resolve with empty name and hash") {
        RetrieveDocumentRequest request;

        auto result = fixture.documentService_->retrieve(request);

        CHECK_FALSE(result);
    }

    SECTION("Resolve relative path from cwd") {
        auto originalCwd = std::filesystem::current_path();
        std::filesystem::current_path(fixture.testDir_);

        RetrieveDocumentRequest request;
        request.name = "test1.txt";

        auto result = fixture.documentService_->retrieve(request);

        std::filesystem::current_path(originalCwd);

        REQUIRE(result);
        REQUIRE(result.value().document.has_value());
        CHECK_FALSE(result.value().document->hash.empty());
    }
}

TEST_CASE("DocumentService - Deletion", "[document][service][deletion]") {
    DocumentFixture fixture;

    SECTION("Delete document by name") {
        DeleteByNameRequest request;
        request.name = (fixture.testDir_ / "test2.md").string();

        auto result = fixture.documentService_->deleteByName(request);

        REQUIRE(result);
        CHECK_FALSE(result.value().deleted.empty());
    }

    SECTION("Delete aborts before local mutation when durable intent staging fails") {
        DeleteByNameRequest request;
        request.name = (fixture.testDir_ / "test2.md").string();
        std::string stagedHash;
        request.beforeDelete = [&](std::string_view hash) -> Result<void> {
            stagedHash = hash;
            return Error{ErrorCode::IOError, "injected outbox failure"};
        };

        auto result = fixture.documentService_->deleteByName(request);

        REQUIRE(result);
        CHECK(stagedHash == fixture.testHash2_);
        CHECK(result.value().deleted.empty());
        REQUIRE(result.value().errors.size() == 1);
        auto retained = fixture.metadataRepo_->getDocumentByHash(fixture.testHash2_);
        REQUIRE(retained);
        REQUIRE(retained.value().has_value());
        auto content = fixture.contentStore_->exists(fixture.testHash2_);
        REQUIRE(content);
        CHECK(content.value());
    }

    SECTION("Delete document removes vector rows") {
        yams::test::ScopedEnvVar enableVectors("YAMS_DISABLE_VECTORS",
                                               std::optional<std::string>("0"));
        yams::test::ScopedEnvVar enableSqliteVecInit("YAMS_SQLITE_VEC_SKIP_INIT",
                                                     std::optional<std::string>("0"));

        yams::vector::VectorDatabaseConfig config;
        config.database_path = ":memory:";
        config.embedding_dim = 4;
        config.create_if_missing = true;
        config.use_in_memory = true;

        auto vectorDb = std::make_shared<yams::vector::VectorDatabase>(config);
        if (!vectorDb->initialize()) {
            SKIP(std::string("Vector database unavailable: ") + vectorDb->getLastError());
        }

        yams::vector::VectorRecord record;
        record.chunk_id = "delete_cleanup_chunk";
        record.document_hash = fixture.testHash2_;
        record.embedding = {1.0f, 0.0f, 0.0f, 0.0f};
        record.content = "vector cleanup content";
        record.start_offset = 0;
        record.end_offset = 22;
        REQUIRE(vectorDb->insertVector(record));
        REQUIRE(vectorDb->hasEmbedding(fixture.testHash2_));

        fixture.appContext_.vectorDatabase = vectorDb;
        fixture.documentService_ = makeDocumentService(fixture.appContext_);

        DeleteByNameRequest request;
        request.name = (fixture.testDir_ / "test2.md").string();

        auto result = fixture.documentService_->deleteByName(request);

        REQUIRE(result);
        CHECK_FALSE(result.value().deleted.empty());
        CHECK_FALSE(vectorDb->hasEmbedding(fixture.testHash2_));
    }

    SECTION("Delete document cleans orphan metadata when content is already missing") {
        auto removed = fixture.contentStore_->remove(fixture.testHash2_);
        REQUIRE(removed);

        auto before = fixture.metadataRepo_->getDocumentByHash(fixture.testHash2_);
        REQUIRE(before);
        REQUIRE(before.value().has_value());

        DeleteByNameRequest request;
        request.name = (fixture.testDir_ / "test2.md").string();

        auto result = fixture.documentService_->deleteByName(request);

        REQUIRE(result);
        CHECK(result.value().errors.empty());
        REQUIRE((result.value().deleted.size() == 1));
        CHECK(result.value().deleted.front().deleted);

        auto after = fixture.metadataRepo_->getDocumentByHash(fixture.testHash2_);
        REQUIRE(after);
        CHECK_FALSE(after.value().has_value());
    }

    SECTION("Delete document force-cleans metadata when store removal reports corruption") {
        auto failingStore = std::make_shared<RemoveFailingContentStore>(
            fixture.contentStore_, fixture.testHash2_, ErrorCode::CorruptedData);
        fixture.appContext_.store = failingStore;
        fixture.documentService_ = makeDocumentService(fixture.appContext_);

        DeleteByNameRequest request;
        request.name = (fixture.testDir_ / "test2.md").string();

        auto failed = fixture.documentService_->deleteByName(request);
        REQUIRE(failed);
        CHECK(failed.value().deleted.empty());
        REQUIRE((failed.value().errors.size() == 1));

        auto stillPresent = fixture.metadataRepo_->getDocumentByHash(fixture.testHash2_);
        REQUIRE(stillPresent);
        REQUIRE(stillPresent.value().has_value());

        request.force = true;
        auto forced = fixture.documentService_->deleteByName(request);
        REQUIRE(forced);
        CHECK(forced.value().errors.empty());
        REQUIRE((forced.value().deleted.size() == 1));
        CHECK(forced.value().deleted.front().deleted);

        auto after = fixture.metadataRepo_->getDocumentByHash(fixture.testHash2_);
        REQUIRE(after);
        CHECK_FALSE(after.value().has_value());
    }

    SECTION("Delete document force-cleans metadata for an invalid manifest") {
        auto failingStore = std::make_shared<RemoveFailingContentStore>(
            fixture.contentStore_, fixture.testHash2_, ErrorCode::ManifestInvalid);
        fixture.appContext_.store = failingStore;
        fixture.documentService_ = makeDocumentService(fixture.appContext_);

        DeleteByNameRequest request;
        request.name = (fixture.testDir_ / "test2.md").string();
        request.force = true;

        auto result = fixture.documentService_->deleteByName(request);

        REQUIRE(result);
        CHECK(result.value().errors.empty());
        REQUIRE((result.value().deleted.size() == 1));
        CHECK(result.value().deleted.front().deleted);

        auto after = fixture.metadataRepo_->getDocumentByHash(fixture.testHash2_);
        REQUIRE(after);
        CHECK_FALSE(after.value().has_value());
    }

    SECTION("Delete with keepRefs removes metadata and graph but retains content") {
        auto kgStoreRes = yams::metadata::makeSqliteKnowledgeGraphStore(*fixture.pool_);
        REQUIRE(kgStoreRes);
        std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore(kgStoreRes.value().release());

        yams::metadata::KGNode node;
        node.nodeKey = "doc:" + fixture.testHash2_;
        node.type = "document";
        REQUIRE(kgStore->upsertNode(node));

        fixture.appContext_.kgStore = kgStore;
        fixture.documentService_ = makeDocumentService(fixture.appContext_);

        DeleteByNameRequest request;
        request.name = (fixture.testDir_ / "test2.md").string();
        request.keepRefs = true;

        auto result = fixture.documentService_->deleteByName(request);

        REQUIRE(result);
        CHECK(result.value().errors.empty());
        REQUIRE((result.value().deleted.size() == 1));
        CHECK_FALSE(result.value().deleted.front().contentRemoved);

        auto contentAfter = fixture.contentStore_->exists(fixture.testHash2_);
        REQUIRE(contentAfter);
        CHECK(contentAfter.value());
        auto documentAfter = fixture.metadataRepo_->getDocumentByHash(fixture.testHash2_);
        REQUIRE(documentAfter);
        CHECK_FALSE(documentAfter.value().has_value());
        auto graphAfter = kgStore->getNodeByKey("doc:" + fixture.testHash2_);
        REQUIRE(graphAfter);
        CHECK_FALSE(graphAfter.value().has_value());
    }

    SECTION("Content removal failure leaves document, metadata, and KG fully intact") {
        auto kgStoreRes = yams::metadata::makeSqliteKnowledgeGraphStore(*fixture.pool_);
        REQUIRE(kgStoreRes);
        std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore =
            std::move(kgStoreRes.value());

        yams::metadata::KGNode node;
        node.nodeKey = "doc:" + fixture.testHash2_;
        node.type = "document";
        auto upserted = kgStore->upsertNode(node);
        REQUIRE(upserted);

        auto kgBefore = kgStore->getNodeByKey("doc:" + fixture.testHash2_);
        REQUIRE(kgBefore);
        REQUIRE(kgBefore.value().has_value());

        auto failingStore = std::make_shared<RemoveFailingContentStore>(
            fixture.contentStore_, fixture.testHash2_,
            Error{ErrorCode::IOError, "simulated content removal failure"});
        fixture.appContext_.store = failingStore;
        fixture.appContext_.kgStore = kgStore;
        fixture.documentService_ = makeDocumentService(fixture.appContext_);

        DeleteByNameRequest request;
        request.name = (fixture.testDir_ / "test2.md").string();

        auto result = fixture.documentService_->deleteByName(request);
        REQUIRE(result);
        CHECK(result.value().deleted.empty());
        REQUIRE((result.value().errors.size() == 1));

        // Document row + metadata must survive the content-removal failure.
        auto docAfter = fixture.metadataRepo_->getDocumentByHash(fixture.testHash2_);
        REQUIRE(docAfter);
        REQUIRE(docAfter.value().has_value());

        // KG node must also survive (no partial delete).
        auto kgAfter = kgStore->getNodeByKey("doc:" + fixture.testHash2_);
        REQUIRE(kgAfter);
        CHECK(kgAfter.value().has_value());
    }

    SECTION("Graph cleanup failure is reported and recoverable after content removal") {
        auto kgStoreRes = yams::metadata::makeSqliteKnowledgeGraphStore(*fixture.pool_);
        REQUIRE(kgStoreRes);
        std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore(kgStoreRes.value().release());

        yams::metadata::KGNode node;
        node.nodeKey = "doc:" + fixture.testHash2_;
        node.type = "document";
        REQUIRE(kgStore->upsertNode(node));

        const std::string triggerSql =
            "CREATE TRIGGER fail_document_graph_delete BEFORE DELETE ON kg_nodes "
            "WHEN OLD.node_key = 'doc:" +
            fixture.testHash2_ +
            "' BEGIN SELECT RAISE(ABORT, 'simulated graph cleanup failure'); END";
        REQUIRE(fixture.database_->execute(triggerSql));

        fixture.appContext_.kgStore = kgStore;
        fixture.documentService_ = makeDocumentService(fixture.appContext_);

        DeleteByNameRequest request;
        request.hash = fixture.testHash2_;
        auto firstAttempt = fixture.documentService_->deleteByName(request);

        REQUIRE(firstAttempt);
        CHECK(firstAttempt.value().deleted.empty());
        CHECK((firstAttempt.value().errors.size() == 1));

        auto documentAfterFailure = fixture.metadataRepo_->getDocumentByHash(fixture.testHash2_);
        REQUIRE(documentAfterFailure);
        CHECK(documentAfterFailure.value().has_value());
        auto graphAfterFailure = kgStore->getNodeByKey("doc:" + fixture.testHash2_);
        REQUIRE(graphAfterFailure);
        CHECK(graphAfterFailure.value().has_value());

        REQUIRE(fixture.database_->execute("DROP TRIGGER fail_document_graph_delete"));
        auto retry = fixture.documentService_->deleteByName(request);

        REQUIRE(retry);
        CHECK(retry.value().errors.empty());
        CHECK((retry.value().deleted.size() == 1));
        if (!retry.value().deleted.empty()) {
            CHECK(retry.value().deleted.front().deleted);
        }
        auto documentAfterRetry = fixture.metadataRepo_->getDocumentByHash(fixture.testHash2_);
        REQUIRE(documentAfterRetry);
        CHECK_FALSE(documentAfterRetry.value().has_value());
        auto graphAfterRetry = kgStore->getNodeByKey("doc:" + fixture.testHash2_);
        REQUIRE(graphAfterRetry);
        CHECK_FALSE(graphAfterRetry.value().has_value());
    }

    SECTION("Successful content removal cascades to metadata and KG") {
        auto kgStoreRes = yams::metadata::makeSqliteKnowledgeGraphStore(*fixture.pool_);
        REQUIRE(kgStoreRes);
        std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore =
            std::move(kgStoreRes.value());

        yams::metadata::KGNode node;
        node.nodeKey = "doc:" + fixture.testHash2_;
        node.type = "document";
        auto upserted = kgStore->upsertNode(node);
        REQUIRE(upserted);

        fixture.appContext_.kgStore = kgStore;
        fixture.documentService_ = makeDocumentService(fixture.appContext_);

        DeleteByNameRequest request;
        request.name = (fixture.testDir_ / "test2.md").string();

        auto result = fixture.documentService_->deleteByName(request);
        REQUIRE(result);
        CHECK(result.value().errors.empty());
        REQUIRE((result.value().deleted.size() == 1));
        CHECK(result.value().deleted.front().deleted);

        auto docAfter = fixture.metadataRepo_->getDocumentByHash(fixture.testHash2_);
        REQUIRE(docAfter);
        CHECK_FALSE(docAfter.value().has_value());

        auto kgAfter = kgStore->getNodeByKey("doc:" + fixture.testHash2_);
        REQUIRE(kgAfter);
        CHECK_FALSE(kgAfter.value().has_value());
    }

    SECTION("Delete document by raw hash removes content even without metadata") {
        auto rawPath = fixture.testDir_ / "raw-content.txt";
        std::ofstream{rawPath} << "raw content without metadata";

        auto stored = fixture.contentStore_->store(rawPath, ContentMetadata{});
        REQUIRE(stored);
        const auto hash = stored.value().contentHash;
        auto existsBefore = fixture.contentStore_->exists(hash);
        REQUIRE(existsBefore);
        REQUIRE(existsBefore.value());

        DeleteByNameRequest request;
        request.hash = hash;

        auto result = fixture.documentService_->deleteByName(request);

        REQUIRE(result);
        CHECK(result.value().errors.empty());
        REQUIRE((result.value().deleted.size() == 1));
        CHECK(result.value().deleted.front().deleted);
        auto removedAgain = fixture.contentStore_->remove(hash);
        REQUIRE(removedAgain);
        CHECK_FALSE(removedAgain.value());
    }
}

TEST_CASE("DocumentService - Version Retention", "[document][service][retention]") {
    DocumentFixture fixture;
    std::vector<std::string> hashes;
    constexpr std::string_view kSeriesKey = "history.txt";

    for (int version = 1; version <= 3; ++version) {
        StoreDocumentRequest request;
        request.name = std::string(kSeriesKey);
        request.content = "revision " + std::to_string(version);
        auto stored = fixture.documentService_->store(request);
        REQUIRE(stored);
        hashes.push_back(stored.value().hash);

        auto document = fixture.metadataRepo_->getDocumentByHash(stored.value().hash);
        REQUIRE(document);
        REQUIRE(document.value().has_value());
        REQUIRE(fixture.metadataRepo_->setMetadata(document.value()->id, "series_key",
                                                   MetadataValue(std::string(kSeriesKey))));
        REQUIRE(fixture.metadataRepo_->setMetadata(document.value()->id, "version",
                                                   MetadataValue(static_cast<int64_t>(version))));
        REQUIRE(fixture.metadataRepo_->setMetadata(document.value()->id, "is_latest",
                                                   MetadataValue(version == 3)));
    }

    auto preview = fixture.documentService_->pruneVersions({.keepLatest = 1, .dryRun = true});
    REQUIRE(preview);
    CHECK(preview.value().dryRun);
    REQUIRE((preview.value().deleted.size() == 2));
    for (const auto& hash : hashes) {
        auto document = fixture.metadataRepo_->getDocumentByHash(hash);
        REQUIRE(document);
        CHECK(document.value().has_value());
    }

    auto applied = fixture.documentService_->pruneVersions({.keepLatest = 1, .dryRun = false});
    REQUIRE(applied);
    CHECK_FALSE(applied.value().dryRun);
    REQUIRE(applied.value().errors.empty());
    REQUIRE((applied.value().deleted.size() == 2));

    for (std::size_t index = 0; index < hashes.size() - 1; ++index) {
        auto document = fixture.metadataRepo_->getDocumentByHash(hashes[index]);
        REQUIRE(document);
        CHECK_FALSE(document.value().has_value());
    }
    auto latest = fixture.metadataRepo_->getDocumentByHash(hashes.back());
    REQUIRE(latest);
    CHECK(latest.value().has_value());
}

TEST_CASE("DocumentService retention protects current shared-content locations",
          "[document][service][retention][path-identity]") {
    DocumentFixture fixture;
    std::vector<std::string> hashes;
    for (int version = 1; version <= 3; ++version) {
        StoreDocumentRequest request;
        request.name = "shared-history.txt";
        request.content = "shared revision " + std::to_string(version);
        auto stored = fixture.documentService_->store(request);
        REQUIRE(stored);
        hashes.push_back(stored.value().hash);
        auto document = fixture.metadataRepo_->getDocumentByHash(hashes.back());
        REQUIRE(document);
        REQUIRE(document.value().has_value());
        REQUIRE(fixture.metadataRepo_->setMetadata(
            document.value()->id, "series_key", MetadataValue(std::string("shared-history.txt"))));
        REQUIRE(fixture.metadataRepo_->setMetadata(document.value()->id, "version",
                                                   MetadataValue(static_cast<int64_t>(version))));
        REQUIRE(fixture.metadataRepo_->setMetadata(document.value()->id, "is_latest",
                                                   MetadataValue(version == 3)));
    }
    StoreDocumentRequest alias;
    alias.name = (fixture.testDir_ / "retained-alias.txt").string();
    alias.content = "shared revision 1";
    auto storedAlias = fixture.documentService_->store(alias);
    REQUIRE(storedAlias);
    REQUIRE(storedAlias.value().hash == hashes.front());
    auto currentAlias = fixture.metadataRepo_->findDocumentByExactPath(alias.name);
    REQUIRE(currentAlias);
    REQUIRE(currentAlias.value().has_value());

    auto preview = fixture.documentService_->pruneVersions(
        {.keepLatest = 1, .seriesKey = "shared-history.txt", .dryRun = true});
    REQUIRE(preview);
    REQUIRE(preview.value().errors.empty());
    REQUIRE(preview.value().count == 1);
    REQUIRE(preview.value().deleted.size() == 1);
    CHECK(preview.value().deleted.front().hash == hashes[1]);

    auto applied = fixture.documentService_->pruneVersions(
        {.keepLatest = 1, .seriesKey = "shared-history.txt", .dryRun = false});
    REQUIRE(applied);
    REQUIRE(applied.value().errors.empty());
    REQUIRE(applied.value().count == 1);
    REQUIRE(applied.value().deleted.size() == 1);
    CHECK(applied.value().deleted.front().hash == hashes[1]);
    auto retained = fixture.metadataRepo_->getDocumentByHash(hashes.front());
    REQUIRE(retained);
    REQUIRE(retained.value().has_value());
    auto content = fixture.contentStore_->exists(hashes.front());
    REQUIRE(content);
    CHECK(content.value());
    auto aliasAfter = fixture.metadataRepo_->findDocumentByExactPath(alias.name);
    REQUIRE(aliasAfter);
    REQUIRE(aliasAfter.value().has_value());
    CHECK(aliasAfter.value()->id == currentAlias.value()->id);
    auto removed = fixture.metadataRepo_->getDocumentByHash(hashes[1]);
    REQUIRE(removed);
    CHECK_FALSE(removed.value().has_value());
    auto latest = fixture.metadataRepo_->getDocumentByHash(hashes.back());
    REQUIRE(latest);
    REQUIRE(latest.value().has_value());
    auto currentHead = fixture.metadataRepo_->findDocumentByExactPath(latest.value()->filePath);
    REQUIRE(currentHead);
    REQUIRE(currentHead.value().has_value());
    CHECK(currentHead.value()->sha256Hash == hashes.back());
}

TEST_CASE("DocumentService - Error Handling", "[document][service][errors]") {
    DocumentFixture fixture;

    SECTION("Emit helpful message on file not found with commas") {
        class NotFoundStore : public IContentStore {
        public:
            Result<StoreResult> store(const std::filesystem::path& path, const ContentMetadata&,
                                      api::ProgressCallback) override {
                return Error{ErrorCode::FileNotFound,
                             std::string("File not found: ") + path.string()};
            }
            Result<RetrieveResult> retrieve(const std::string&, const std::filesystem::path&,
                                            api::ProgressCallback) override {
                return ErrorCode::NotImplemented;
            }
            Result<StoreResult> storeStream(std::istream&, const ContentMetadata&,
                                            api::ProgressCallback) override {
                return ErrorCode::NotImplemented;
            }
            Result<RetrieveResult> retrieveStream(const std::string&, std::ostream&,
                                                  api::ProgressCallback) override {
                return ErrorCode::NotImplemented;
            }
            Result<StoreResult> storeBytes(std::span<const std::byte>,
                                           const ContentMetadata&) override {
                return ErrorCode::NotImplemented;
            }
            Result<std::vector<std::byte>> retrieveBytes(const std::string&) override {
                return ErrorCode::NotImplemented;
            }
            Result<std::vector<std::byte>> retrieveBytesPrefix(const std::string&,
                                                               std::size_t) override {
                return ErrorCode::NotImplemented;
            }
            Result<RawContent> retrieveRaw(const std::string&) override {
                return ErrorCode::NotImplemented;
            }
            std::future<Result<RawContent>> retrieveRawAsync(const std::string&) override {
                return std::async(std::launch::deferred,
                                  [] { return Result<RawContent>(ErrorCode::NotImplemented); });
            }
            Result<bool> exists(const std::string&) const override {
                return ErrorCode::NotImplemented;
            }
            Result<bool> remove(const std::string&) override { return ErrorCode::NotImplemented; }
            Result<ContentMetadata> getMetadata(const std::string&) const override {
                return ErrorCode::NotImplemented;
            }
            Result<void> updateMetadata(const std::string&, const ContentMetadata&) override {
                return ErrorCode::NotImplemented;
            }
            std::vector<Result<StoreResult>>
            storeBatch(const std::vector<std::filesystem::path>&,
                       const std::vector<ContentMetadata>&) override {
                return {};
            }
            std::vector<Result<bool>> removeBatch(const std::vector<std::string>&) override {
                return {};
            }
            ContentStoreStats getStats() const override { return {}; }
            HealthStatus checkHealth() const override { return {}; }
            Result<void> verify(api::ProgressCallback) override {
                return ErrorCode::NotImplemented;
            }
            Result<void> compact(api::ProgressCallback) override {
                return ErrorCode::NotImplemented;
            }
            Result<void> garbageCollect(api::ProgressCallback) override {
                return ErrorCode::NotImplemented;
            }
        };

        AppContext ctx;
        ctx.store = std::make_shared<NotFoundStore>();
        auto svc = makeDocumentService(ctx);

        StoreDocumentRequest req;
        req.path = "a,b,c";
        auto r = svc->store(req);

        REQUIRE_FALSE(r);
        CHECK((r.error().code == ErrorCode::FileNotFound));
        auto msg = r.error().message;
        CHECK((msg.find("a,b,c") != std::string::npos));
        CHECK((msg.find("commas") != std::string::npos));
    }
}

TEST_CASE("DocumentService - Performance", "[document][service][performance]") {
    DocumentFixture fixture;

    SECTION("List performance") {
        auto start = std::chrono::steady_clock::now();

        ListDocumentsRequest request;
        request.limit = 100;

        auto result = fixture.documentService_->list(request);

        auto end = std::chrono::steady_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end - start);

        REQUIRE(result);
        CHECK((duration.count() < 1000));
    }

    SECTION("Retrieval performance") {
        REQUIRE_FALSE(fixture.testHash1_.empty());

        auto start = std::chrono::steady_clock::now();

        RetrieveDocumentRequest request;
        request.hash = fixture.testHash1_;

        auto result = fixture.documentService_->retrieve(request);

        auto end = std::chrono::steady_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end - start);

        REQUIRE(result);
        CHECK((duration.count() < 1000));
    }
}

TEST_CASE("DocumentService - Integration", "[document][service][integration]") {
    DocumentFixture fixture;

    SECTION("Search integration") {
        ListDocumentsRequest request;
        request.limit = 100;

        auto result = fixture.documentService_->list(request);

        REQUIRE(result);
        CHECK((result.value().documents.size() >= 2));
    }

    SECTION("Service context integration") {
        REQUIRE(fixture.documentService_);
        CHECK(fixture.appContext_.store);
        CHECK(fixture.appContext_.metadataRepo);
    }

    SECTION("Inline extensionless binary content is not forced to text") {
        StoreDocumentRequest request;
        request.name = "88f051b8c01feda0b07cc00112233445";
        request.content = "?<<?"
                          "?Y?"
                          "?<[o+?g?<R`g=?#!={?;=?t?:}?";

        auto stored = fixture.documentService_->store(request);

        REQUIRE(stored);
        auto doc = fixture.metadataRepo_->getDocumentByHash(stored.value().hash);
        REQUIRE(doc);
        REQUIRE(doc.value().has_value());
        CHECK((doc.value()->mimeType == "application/octet-stream"));
        CHECK_FALSE(doc.value()->contentExtracted);
    }

    SECTION("Retrieve with acceptCompressed passes through single-chunk CNRK frame without "
            "recompression") {
        // 8 KiB compressible payload: fits in a single 64 KiB chunk and exceeds the 1 KiB
        // compression floor, so it is stored as a CNRK Zstd frame on disk.
        std::string payload;
        payload.reserve(8192);
        for (int i = 0; i < 256; ++i) {
            payload += "yams-passthrough-line-0123456789\n";
        }

        StoreDocumentRequest storeReq;
        storeReq.name = "passthrough.txt";
        storeReq.content = payload;
        auto stored = fixture.documentService_->store(storeReq);
        REQUIRE(stored);

        // Verify the on-disk raw object is a CNRK Zstd frame.
        auto rawDisk = fixture.contentStore_->retrieveRaw(stored.value().hash);
        REQUIRE(rawDisk);
        REQUIRE(rawDisk.value().header.has_value());
        CHECK(rawDisk.value().header->algorithm ==
              static_cast<uint8_t>(yams::compression::CompressionAlgorithm::Zstandard));

        RetrieveDocumentRequest getReq;
        getReq.hash = stored.value().hash;
        getReq.includeContent = true;
        getReq.acceptCompressed = true;

        auto retrieved = fixture.documentService_->retrieve(getReq);
        REQUIRE(retrieved);
        REQUIRE(retrieved.value().document.has_value());
        const auto& doc = *retrieved.value().document;
        REQUIRE(doc.content.has_value());
        CHECK(doc.compressed);
        REQUIRE(doc.compressionAlgorithm.has_value());
        CHECK(*doc.compressionAlgorithm ==
              static_cast<uint8_t>(yams::compression::CompressionAlgorithm::Zstandard));
        REQUIRE(doc.uncompressedSize.has_value());
        CHECK(*doc.uncompressedSize == payload.size());

        // Zero-recompression passthrough: wire bytes must match the on-disk CNRK frame exactly.
        const std::string rawDiskStr(reinterpret_cast<const char*>(rawDisk.value().data.data()),
                                     rawDisk.value().data.size());
        CHECK(*doc.content == rawDiskStr);

        // Must decode cleanly via DaemonClient's decodeFramedPayload() to the exact original bytes.
        auto decoded = yams::compression::decodeFramedPayload(std::span<const std::byte>(
            reinterpret_cast<const std::byte*>(doc.content->data()), doc.content->size()));
        REQUIRE(decoded);
        const std::string decodedStr(reinterpret_cast<const char*>(decoded.value().data()),
                                     decoded.value().size());
        CHECK(decodedStr == payload);
    }

    SECTION("Retrieve with acceptCompressed falls back cleanly for small uncompressed and "
            "multi-chunk documents") {
        // 1) Small uncompressed document (< 1 KiB threshold)
        const std::string smallPayload = "small uncompressed document payload";
        StoreDocumentRequest smallReq;
        smallReq.name = "small.txt";
        smallReq.content = smallPayload;
        auto smallStored = fixture.documentService_->store(smallReq);
        REQUIRE(smallStored);

        RetrieveDocumentRequest getSmall;
        getSmall.hash = smallStored.value().hash;
        getSmall.includeContent = true;
        getSmall.acceptCompressed = true;
        auto smallRes = fixture.documentService_->retrieve(getSmall);
        REQUIRE(smallRes);
        REQUIRE(smallRes.value().document.has_value());
        REQUIRE(smallRes.value().document->content.has_value());
        CHECK(smallRes.value().document->compressed);
        auto smallDecoded = yams::compression::decodeFramedPayload(std::span<const std::byte>(
            reinterpret_cast<const std::byte*>(smallRes.value().document->content->data()),
            smallRes.value().document->content->size()));
        REQUIRE(smallDecoded);
        CHECK(std::string(reinterpret_cast<const char*>(smallDecoded.value().data()),
                          smallDecoded.value().size()) == smallPayload);

        // 2) Multi-chunk document (> 256 KiB with 64 KiB target chunk size)
        std::string largePayload;
        largePayload.reserve(300 * 1024);
        for (int i = 0; i < 9600; ++i) {
            largePayload += "chunk-" + std::to_string(i) + "-abcdefghijklmnopqrstuvwxyz\n";
        }
        StoreDocumentRequest largeReq;
        largeReq.name = "large.txt";
        largeReq.content = largePayload;
        auto largeStored = fixture.documentService_->store(largeReq);
        REQUIRE(largeStored);

        RetrieveDocumentRequest getLarge;
        getLarge.hash = largeStored.value().hash;
        getLarge.includeContent = true;
        getLarge.acceptCompressed = true;
        auto largeRes = fixture.documentService_->retrieve(getLarge);
        REQUIRE(largeRes);
        REQUIRE(largeRes.value().document.has_value());
        REQUIRE(largeRes.value().document->content.has_value());
        CHECK(largeRes.value().document->compressed);
        auto largeDecoded = yams::compression::decodeFramedPayload(std::span<const std::byte>(
            reinterpret_cast<const std::byte*>(largeRes.value().document->content->data()),
            largeRes.value().document->content->size()));
        REQUIRE(largeDecoded);
        CHECK(std::string(reinterpret_cast<const char*>(largeDecoded.value().data()),
                          largeDecoded.value().size()) == largePayload);
    }
}

TEST_CASE("DocumentService - Slash-qualified logical --name round-trip",
          "[document][service][name-resolution]") {
    DocumentFixture fixture;

    // Store two inline documents with slash-qualified logical names that share a basename.
    StoreDocumentRequest reqA;
    reqA.name = "r19/swarm12/x";
    reqA.content = "alpha slash-qualified payload";
    auto storedA = fixture.documentService_->store(reqA);
    REQUIRE(storedA);

    StoreDocumentRequest reqB;
    reqB.name = "r19/other/x";
    reqB.content = "beta sibling payload";
    auto storedB = fixture.documentService_->store(reqB);
    REQUIRE(storedB);

    // Inline logical names must NOT have process CWD prepended.
    auto docA = fixture.metadataRepo_->getDocumentByHash(storedA.value().hash);
    REQUIRE(docA);
    REQUIRE(docA.value().has_value());
    CHECK(docA.value()->fileName == "r19/swarm12/x");
    CHECK(docA.value()->filePath == "r19/swarm12/x");

    // Exact path lookup finds the logical name directly.
    auto exactA = fixture.metadataRepo_->findDocumentByExactPath("r19/swarm12/x");
    REQUIRE(exactA);
    REQUIRE(exactA.value().has_value());
    CHECK(exactA.value()->sha256Hash == storedA.value().hash);

    // resolveNameToHash resolves the slash-qualified name unambiguously.
    auto resolvedA = fixture.documentService_->resolveNameToHash("r19/swarm12/x");
    REQUIRE(resolvedA);
    CHECK(resolvedA.value() == storedA.value().hash);

    // updateMetadata by slash-qualified name succeeds on the exact document.
    UpdateMetadataRequest updateReq;
    updateReq.name = "r19/swarm12/x";
    updateReq.keyValues["owner"] = "swarm12";
    auto updated = fixture.documentService_->updateMetadata(updateReq);
    REQUIRE(updated);
    CHECK(updated.value().success);
    CHECK(updated.value().hash == storedA.value().hash);

    // deleteByName deletes ONLY r19/swarm12/x and leaves sibling r19/other/x intact.
    DeleteByNameRequest delReq;
    delReq.name = "r19/swarm12/x";
    auto deleted = fixture.documentService_->deleteByName(delReq);
    REQUIRE(deleted);
    CHECK(deleted.value().count == 1);
    REQUIRE(deleted.value().deleted.size() == 1);
    CHECK(deleted.value().deleted.front().hash == storedA.value().hash);

    auto afterDeleteA = fixture.documentService_->resolveNameToHash("r19/swarm12/x");
    CHECK_FALSE(afterDeleteA.has_value());

    auto stillPresentB = fixture.documentService_->resolveNameToHash("r19/other/x");
    REQUIRE(stillPresentB);
    CHECK(stillPresentB.value() == storedB.value().hash);

    // SQL LIKE '_' in a missing slash-qualified selector must never over-match a sibling via
    // suffix fallback (e.g. deleting "r19/swarm_12/x" must not delete "/legacy/r19/swarmX12/x").
    StoreDocumentRequest reqWildcardSibling;
    reqWildcardSibling.name = "/legacy/r19/swarmX12/x";
    reqWildcardSibling.content = "underscore wildcard sibling payload";
    auto storedSibling = fixture.documentService_->store(reqWildcardSibling);
    REQUIRE(storedSibling);

    DeleteByNameRequest delWildcard;
    delWildcard.name = "r19/swarm_12/x";
    auto delWildcardRes = fixture.documentService_->deleteByName(delWildcard);
    if (delWildcardRes) {
        CHECK(delWildcardRes.value().count == 0);
    }

    auto siblingStillPresent =
        fixture.documentService_->resolveNameToHash("/legacy/r19/swarmX12/x");
    REQUIRE(siblingStillPresent);
    CHECK(siblingStillPresent.value() == storedSibling.value().hash);
}

TEST_CASE("DocumentService::list returns true totalFound and hasMore across pages",
          "[app][document_service][list][pagination][catch2]") {
    DocumentFixture fixture;

    for (int i = 0; i < 5; ++i) {
        StoreDocumentRequest req;
        req.name = "page_doc_" + std::to_string(i) + ".txt";
        req.content = "pagination content payload number " + std::to_string(i);
        auto stored = fixture.documentService_->store(req);
        REQUIRE(stored.has_value());
    }

    {
        ListDocumentsRequest req;
        req.pattern = "page_doc_*.txt";
        req.limit = 2;
        req.offset = 0;
        auto res = fixture.documentService_->list(req);
        REQUIRE(res.has_value());
        CHECK(res.value().documents.size() == 2);
        CHECK(res.value().count == 2);
        CHECK(res.value().totalFound == 5);
        CHECK(res.value().hasMore);
    }

    {
        ListDocumentsRequest req;
        req.pattern = "page_doc_*.txt";
        req.limit = 2;
        req.offset = 2;
        auto res = fixture.documentService_->list(req);
        REQUIRE(res.has_value());
        CHECK(res.value().documents.size() == 2);
        CHECK(res.value().count == 2);
        CHECK(res.value().totalFound == 5);
        CHECK(res.value().hasMore);
    }

    {
        ListDocumentsRequest req;
        req.pattern = "page_doc_*.txt";
        req.limit = 2;
        req.offset = 4;
        auto res = fixture.documentService_->list(req);
        REQUIRE(res.has_value());
        CHECK(res.value().documents.size() == 1);
        CHECK(res.value().count == 1);
        CHECK(res.value().totalFound == 5);
        CHECK_FALSE(res.value().hasMore);
    }

    {
        ListDocumentsRequest req;
        req.pattern = "page_doc_*.txt";
        req.limit = 0;
        req.offset = 0;
        auto res = fixture.documentService_->list(req);
        REQUIRE(res.has_value());
        CHECK(res.value().documents.size() == 5);
        CHECK(res.value().count == 5);
        CHECK(res.value().totalFound == 5);
        CHECK_FALSE(res.value().hasMore);
    }
}

TEST_CASE("DocumentService updateMetadata removes tag rows across non-atomic, atomic, and CAS",
          "[document][service][tags][update]") {
    DocumentFixture fixture;

    auto runCase = [&](const std::string& name, bool atomic, bool useCas) {
        StoreDocumentRequest storeReq;
        storeReq.name = name;
        storeReq.content = "tag persistence payload for " + name;
        storeReq.tags = {"draft", "keep"};
        storeReq.metadata = {{"status", "open"}};

        auto stored = fixture.documentService_->store(storeReq);
        REQUIRE(stored.has_value());
        const auto& hash = stored.value().hash;

        UpdateMetadataRequest updReq;
        updReq.hash = hash;
        updReq.atomic = atomic;
        updReq.addTags = {"verified"};
        updReq.removeTags = {"draft"};
        if (useCas) {
            updReq.expectMetadata = {{"status", "open"}};
            updReq.keyValues = {{"status", "reviewed"}};
        }

        auto updated = fixture.documentService_->updateMetadata(updReq);
        REQUIRE(updated.has_value());
        REQUIRE(updated.value().success);
        REQUIRE(updated.value().documentId.has_value());
        CHECK(updated.value().tagsAdded == 1);
        CHECK(updated.value().tagsRemoved == 1);

        const auto docId = *updated.value().documentId;
        auto tagsRes = fixture.metadataRepo_->getDocumentTags(docId);
        REQUIRE(tagsRes.has_value());
        const auto& tags = tagsRes.value();
        CHECK(std::find(tags.begin(), tags.end(), "verified") != tags.end());
        CHECK(std::find(tags.begin(), tags.end(), "keep") != tags.end());
        CHECK(std::find(tags.begin(), tags.end(), "draft") == tags.end());

        auto removedRow = fixture.metadataRepo_->getMetadata(docId, "tag:draft");
        REQUIRE(removedRow.has_value());
        CHECK_FALSE(removedRow.value().has_value());

        ListDocumentsRequest listVerified;
        listVerified.pattern = name;
        listVerified.tags = {"verified"};
        auto verifiedRes = fixture.documentService_->list(listVerified);
        REQUIRE(verifiedRes.has_value());
        REQUIRE(verifiedRes.value().documents.size() == 1);
        CHECK(verifiedRes.value().documents[0].hash == hash);

        ListDocumentsRequest listDraft;
        listDraft.pattern = name;
        listDraft.tags = {"draft"};
        auto draftRes = fixture.documentService_->list(listDraft);
        REQUIRE(draftRes.has_value());
        CHECK(draftRes.value().documents.empty());
    };

    SECTION("non-atomic path") {
        runCase("tag_non_atomic.txt", /*atomic=*/false, /*useCas=*/false);
    }
    SECTION("atomic path") {
        runCase("tag_atomic.txt", /*atomic=*/true, /*useCas=*/false);
    }
    SECTION("CAS expect-meta path") {
        runCase("tag_cas.txt", /*atomic=*/false, /*useCas=*/true);
    }
}

TEST_CASE("StatsService::getStats reports fileTypes and verbose counts",
          "[app][stats_service][catch2]") {
    DocumentFixture fixture;

    auto baselineIndexedRes = fixture.metadataRepo_->getIndexedDocumentCount();
    REQUIRE(baselineIndexedRes.has_value());
    const int64_t baselineIndexed = baselineIndexedRes.value();

    auto storeDoc = [&](const std::string& name, const std::string& content, bool markExtracted,
                        bool indexInFts) -> std::string {
        StoreDocumentRequest req;
        req.name = name;
        req.content = content;
        auto res = fixture.documentService_->store(req);
        REQUIRE(res.has_value());
        auto docInfo = fixture.metadataRepo_->getDocumentByHash(res.value().hash);
        REQUIRE(docInfo.has_value());
        REQUIRE(docInfo.value().has_value());
        auto updated = docInfo.value().value();
        updated.contentExtracted = markExtracted;
        updated.extractionStatus =
            markExtracted ? ExtractionStatus::Success : ExtractionStatus::Pending;
        REQUIRE(fixture.metadataRepo_->updateDocument(updated).has_value());
        if (indexInFts) {
            REQUIRE(
                fixture.metadataRepo_->indexDocumentContent(updated.id, name, content, "text/plain")
                    .has_value());
        } else {
            REQUIRE(fixture.metadataRepo_->removeFromIndex(updated.id).has_value());
        }
        return res.value().hash;
    };

    // Both alpha.txt and beta.txt have ExtractionStatus::Success, but only alpha.txt is
    // FTS-indexed.
    const std::string hash1 = storeDoc("alpha.txt", "alpha text payload", true, true);
    const std::string hash2 = storeDoc("beta.txt", "beta text payload longer", true, false);
    (void)storeDoc("gamma.md", "# gamma markdown", false, false);

    // CI runs unit tests with vector init bypassed; clear those overrides for this test's
    // in-memory VectorDatabase so tables are created and vector_embeddings is exercised.
    yams::test::ScopedEnvVar clearDisableVectors("YAMS_DISABLE_VECTORS", std::nullopt);
    yams::test::ScopedEnvVar clearDisableVector("YAMS_DISABLE_VECTOR", std::nullopt);
    yams::test::ScopedEnvVar clearDisableVectorDb("YAMS_DISABLE_VECTOR_DB", std::nullopt);
    yams::test::ScopedEnvVar clearSkipVecInit("YAMS_SQLITE_VEC_SKIP_INIT", std::nullopt);
    yams::test::ScopedEnvVar clearVdbInMemory("YAMS_VDB_IN_MEMORY", std::nullopt);

    vector::VectorDatabaseConfig vcfg;
    vcfg.database_path = (fixture.testDir_ / "stats_vectors.db").string();
    vcfg.embedding_dim = 4;
    vcfg.use_in_memory = true;
    auto vectorDb = std::make_shared<vector::VectorDatabase>(vcfg);
    REQUIRE(vectorDb->initialize());

    vector::VectorRecord rec1("chunk_1", hash1, {0.1f, 0.2f, 0.3f, 0.4f}, "alpha");
    vector::VectorRecord rec2("chunk_2", hash2, {0.4f, 0.3f, 0.2f, 0.1f}, "beta");
    REQUIRE(vectorDb->insertVector(rec1));
    REQUIRE(vectorDb->insertVector(rec2));

    auto ctx = fixture.appContext_;
    ctx.vectorDatabase = vectorDb;
    auto statsService = makeStatsService(ctx);
    REQUIRE(statsService != nullptr);

    StatsRequest req;
    req.fileTypes = true;
    req.verbose = true;

    auto statsRes = statsService->getStats(req);
    REQUIRE(statsRes.has_value());
    const auto& stats = statsRes.value();

    CHECK(stats.uniqueHashes == 6);
    REQUIRE(stats.fileTypes.size() == 3);
    CHECK(stats.fileTypes[0].extension == ".txt");
    CHECK(stats.fileTypes[0].count == 3);
    CHECK(stats.fileTypes[1].extension == ".md");
    CHECK(stats.fileTypes[1].count == 2);
    CHECK(stats.fileTypes[2].extension == ".so");
    CHECK(stats.fileTypes[2].count == 1);

    auto expectedIndexed = fixture.metadataRepo_->getIndexedDocumentCount();
    REQUIRE(expectedIndexed.has_value());
    CHECK(expectedIndexed.value() == baselineIndexed + 1);
    auto extractedCount =
        fixture.metadataRepo_->getDocumentCountByExtractionStatus(ExtractionStatus::Success);
    REQUIRE(extractedCount.has_value());
    REQUIRE(extractedCount.value() > expectedIndexed.value());

    REQUIRE(stats.additionalStats.contains("search_indexed_documents"));
    CHECK(stats.additionalStats.at("search_indexed_documents") ==
          static_cast<std::uint64_t>(expectedIndexed.value()));
    CHECK(stats.additionalStats.at("search_indexed_documents") !=
          static_cast<std::uint64_t>(extractedCount.value()));
    REQUIRE(stats.additionalStats.contains("vector_embeddings"));
    CHECK(stats.additionalStats.at("vector_embeddings") == 2);
}

TEST_CASE("DocumentService store and updateMetadata enforce schemas.toml profiles",
          "[document][schema_profiles]") {
    DocumentFixture fixture;

    const auto configDir = fixture.testDir_ / "cfg";
    std::filesystem::create_directories(configDir);
    const auto configPath = configDir / "config.toml";
    const auto schemasPath = configDir / "schemas.toml";

    yams::test::ScopedEnvVar configEnv("YAMS_CONFIG", configPath.string());
    yams::test::ScopedEnvVar compatConfigEnv("YAMS_CONFIG_PATH", std::nullopt);
    yams::config::clearSchemaProfilesCache();

    {
        std::ofstream out(schemasPath, std::ios::trunc);
        REQUIRE(out.good());
        out << R"toml(
[profiles.eng_note]
match_tag = "decision"
required = ["task", "phase", "owner"]
optional = ["status"]
allow_extra = false
mode = "error"

[profiles.eng_note.enum]
phase = ["start", "checkpoint", "complete"]

[profiles.advisory_note]
match_collection = "advisory"
required = ["owner"]
mode = "warn"
)toml";
    }

    // 1. store() rejects invalid metadata when matching profile has mode = "error".
    {
        StoreDocumentRequest invalidReq;
        invalidReq.content = "Decision missing required fields";
        invalidReq.name = "bad-decision.md";
        invalidReq.tags = {"decision"};
        invalidReq.metadata = {{"task", "t-1"}, {"phase", "bogus"}};

        auto res = fixture.documentService_->store(invalidReq);
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::ValidationError);
        CHECK(res.error().message.find("eng_note") != std::string::npos);
        CHECK(res.error().message.find("owner") != std::string::npos);
        CHECK(res.error().message.find("bogus") != std::string::npos);
    }

    // 2. store() rejects unknown explicit schema profile (fail closed).
    {
        StoreDocumentRequest unknownSchemaReq;
        unknownSchemaReq.content = "Explicit unknown schema";
        unknownSchemaReq.name = "unknown-schema.md";
        unknownSchemaReq.metadata = {{"schema", "missing_profile"}};

        auto res = fixture.documentService_->store(unknownSchemaReq);
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::ValidationError);
    }

    // 3. store() accepts valid metadata matching eng_note (allow_extra = false).
    std::string storedHash;
    {
        StoreDocumentRequest validReq;
        validReq.content = "Valid decision note";
        validReq.name = "good-decision.md";
        validReq.tags = {"decision"};
        validReq.metadata = {{"task", "t-1"}, {"phase", "start"}, {"owner", "alice"}};

        auto res = fixture.documentService_->store(validReq);
        REQUIRE(res.has_value());
        storedHash = res.value().hash;
        REQUIRE_FALSE(storedHash.empty());
    }

    // 4. updateMetadata() merges existing metadata/tags so partial update succeeds even under
    //    allow_extra = false (persisted YAMS bookkeeping keys like snapshot_id do not trip it).
    {
        UpdateMetadataRequest partialOk;
        partialOk.hash = storedHash;
        partialOk.keyValues = {{"status", "in_progress"}};

        auto res = fixture.documentService_->updateMetadata(partialOk);
        REQUIRE(res.has_value());
        CHECK(res.value().updatesApplied == 1);
    }

    // 5. updateMetadata() rejects invalid enum update and leaves persisted metadata untouched.
    {
        UpdateMetadataRequest badEnum;
        badEnum.hash = storedHash;
        badEnum.pairs = {"phase=invalid_phase"};

        auto res = fixture.documentService_->updateMetadata(badEnum);
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::ValidationError);

        auto doc = fixture.metadataRepo_->getDocumentByHash(storedHash);
        REQUIRE(doc.has_value());
        REQUIRE(doc.value().has_value());
        auto meta = fixture.metadataRepo_->getAllMetadata(doc.value()->id);
        REQUIRE(meta.has_value());
        CHECK(meta.value().at("phase").asString() == "start");
    }

    // 6. updateMetadata() rejects unexpected extra key when allow_extra = false.
    {
        UpdateMetadataRequest extraKey;
        extraKey.hash = storedHash;
        extraKey.keyValues = {{"unexpected_field", "boom"}};

        auto res = fixture.documentService_->updateMetadata(extraKey);
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::ValidationError);
        CHECK(res.error().message.find("unexpected_field") != std::string::npos);
    }

    // 7. updateMetadata() rejects clearing a required key to empty.
    {
        UpdateMetadataRequest clearReq;
        clearReq.hash = storedHash;
        clearReq.keyValues = {{"owner", ""}};

        auto res = fixture.documentService_->updateMetadata(clearReq);
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::ValidationError);
    }

    // 8. Adding a triggering tag onto an existing document without required keys is rejected.
    {
        StoreDocumentRequest plainReq;
        plainReq.content = "Plain note without schema trigger";
        plainReq.name = "plain-note.md";
        auto plainRes = fixture.documentService_->store(plainReq);
        REQUIRE(plainRes.has_value());

        UpdateMetadataRequest addTriggerTag;
        addTriggerTag.hash = plainRes.value().hash;
        addTriggerTag.addTags = {"decision"};

        auto updRes = fixture.documentService_->updateMetadata(addTriggerTag);
        REQUIRE_FALSE(updRes.has_value());
        CHECK(updRes.error().code == ErrorCode::ValidationError);

        // Passing the same tag in both addTags and removeTags when the tag did not previously
        // exist still adds the tag in updateMetadata, so it must NOT bypass schema validation.
        UpdateMetadataRequest addAndRemoveNonExistentTag;
        addAndRemoveNonExistentTag.hash = plainRes.value().hash;
        addAndRemoveNonExistentTag.addTags = {"decision"};
        addAndRemoveNonExistentTag.removeTags = {"decision"};

        auto bypassRes = fixture.documentService_->updateMetadata(addAndRemoveNonExistentTag);
        REQUIRE_FALSE(bypassRes.has_value());
        CHECK(bypassRes.error().code == ErrorCode::ValidationError);
    }

    // 9. mode = "warn" allows store even when required keys are missing.
    {
        StoreDocumentRequest warnReq;
        warnReq.content = "Advisory note";
        warnReq.name = "advisory-note.md";
        warnReq.collection = "advisory";

        auto res = fixture.documentService_->store(warnReq);
        REQUIRE(res.has_value());
    }

    // 10. storeBatch() enforces schemas.toml per item without dropping valid siblings.
    {
        StoreDocumentRequest badBatchItem;
        badBatchItem.content = "Invalid batch decision";
        badBatchItem.name = "batch-bad.md";
        badBatchItem.tags = {"decision"};
        badBatchItem.metadata = {{"task", "t-2"}}; // missing phase and owner

        StoreDocumentRequest goodBatchItem;
        goodBatchItem.content = "Valid batch decision";
        goodBatchItem.name = "batch-good.md";
        goodBatchItem.tags = {"decision"};
        goodBatchItem.metadata = {{"task", "t-2"}, {"phase", "complete"}, {"owner", "bob"}};

        auto results = fixture.documentService_->storeBatch({badBatchItem, goodBatchItem});
        REQUIRE(results.size() == 2);
        REQUIRE_FALSE(results[0].has_value());
        CHECK(results[0].error().code == ErrorCode::ValidationError);
        REQUIRE(results[1].has_value());
        CHECK_FALSE(results[1].value().hash.empty());
    }

    yams::config::clearSchemaProfilesCache();
}

TEST_CASE("DocumentService fails closed with IOError when schemas.toml cannot be stat'd",
          "[document][schema_profiles][io_error]") {
    DocumentFixture fixture;

    const auto configDir = fixture.testDir_ / "cfg_io_err";
    std::filesystem::create_directories(configDir);
    const auto configPath = configDir / "config.toml";
    const auto schemasPath = configDir / "schemas.toml";

    std::error_code linkEc;
    std::filesystem::create_symlink("schemas.toml", schemasPath, linkEc);
    if (linkEc) {
        SUCCEED("Symlink creation unavailable on this host");
        return;
    }

    yams::test::ScopedEnvVar configEnv("YAMS_CONFIG", configPath.string());
    yams::test::ScopedEnvVar compatConfigEnv("YAMS_CONFIG_PATH", std::nullopt);
    yams::config::clearSchemaProfilesCache();

    // store() must fail closed with IOError.
    {
        StoreDocumentRequest req;
        req.content = "Should fail closed on stat error";
        req.name = "io-err-store.md";
        auto res = fixture.documentService_->store(req);
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::IOError);
    }

    // storeBatch() must fail closed with IOError for every item.
    {
        StoreDocumentRequest req;
        req.content = "Should fail closed in batch";
        req.name = "io-err-batch.md";
        auto results = fixture.documentService_->storeBatch({req});
        REQUIRE(results.size() == 1);
        REQUIRE_FALSE(results[0].has_value());
        CHECK(results[0].error().code == ErrorCode::IOError);
    }

    // updateMetadata() must fail closed with IOError.
    {
        UpdateMetadataRequest req;
        req.hash = fixture.testHash1_;
        req.keyValues = {{"status", "active"}};
        auto res = fixture.documentService_->updateMetadata(req);
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::IOError);
    }

    yams::config::clearSchemaProfilesCache();
}

TEST_CASE("DocumentService updateMetadata serializes concurrent schema validation and writes",
          "[document][schema_profiles][concurrency]") {
    DocumentFixture fixture;

    const auto configDir = fixture.testDir_ / "cfg_concurrent";
    std::filesystem::create_directories(configDir);
    const auto configPath = configDir / "config.toml";
    const auto schemasPath = configDir / "schemas.toml";

    yams::test::ScopedEnvVar configEnv("YAMS_CONFIG", configPath.string());
    yams::test::ScopedEnvVar compatConfigEnv("YAMS_CONFIG_PATH", std::nullopt);
    yams::config::clearSchemaProfilesCache();

    {
        std::ofstream out(schemasPath, std::ios::trunc);
        REQUIRE(out.good());
        out << R"toml(
[profiles.eng_note]
match_tag = "decision"
required = ["task", "phase", "owner"]
mode = "error"
)toml";
    }

    constexpr int kIterations = 16;
    for (int iter = 0; iter < kIterations; ++iter) {
        StoreDocumentRequest initReq;
        initReq.content = "Concurrent schema validation doc " + std::to_string(iter);
        initReq.name = "concurrent-doc-" + std::to_string(iter) + ".md";
        initReq.metadata = {
            {"task", "t-" + std::to_string(iter)}, {"phase", "start"}, {"owner", "alice"}};

        auto stored = fixture.documentService_->store(initReq);
        REQUIRE(stored.has_value());
        const std::string docHash = stored.value().hash;

        std::atomic<int> ready{0};
        std::atomic<bool> go{false};

        Result<UpdateMetadataResponse> clearOwnerRes = Error{ErrorCode::InternalError, "unset"};
        Result<UpdateMetadataResponse> activateProfileRes =
            Error{ErrorCode::InternalError, "unset"};

        std::thread tClear([&] {
            UpdateMetadataRequest req;
            req.hash = docHash;
            req.keyValues = {{"owner", ""}};
            ready.fetch_add(1, std::memory_order_release);
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            clearOwnerRes = fixture.documentService_->updateMetadata(req);
        });

        std::thread tActivate([&] {
            UpdateMetadataRequest req;
            req.hash = docHash;
            req.addTags = {"decision"};
            ready.fetch_add(1, std::memory_order_release);
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            activateProfileRes = fixture.documentService_->updateMetadata(req);
        });

        while (ready.load(std::memory_order_acquire) < 2) {
            std::this_thread::yield();
        }
        go.store(true, std::memory_order_release);

        tClear.join();
        tActivate.join();

        // Exactly one of the two conflicting updates may succeed; the other must be rejected
        // by schema validation after observing the committed state of the first.
        const bool clearOk = clearOwnerRes.has_value();
        const bool activateOk = activateProfileRes.has_value();
        REQUIRE(clearOk != activateOk);
        if (!clearOk) {
            CHECK(clearOwnerRes.error().code == ErrorCode::ValidationError);
        } else {
            CHECK(activateProfileRes.error().code == ErrorCode::ValidationError);
        }

        // Verify persisted metadata never violates the schema.
        auto doc = fixture.metadataRepo_->getDocumentByHash(docHash);
        REQUIRE(doc.has_value());
        REQUIRE(doc.value().has_value());
        auto persisted = fixture.metadataRepo_->getAllMetadata(doc.value()->id);
        REQUIRE(persisted.has_value());

        yams::config::SchemaValidationInput finalInput;
        for (const auto& [k, v] : persisted.value()) {
            const std::string valStr = v.asString();
            if (k.starts_with("tag:")) {
                if (!valStr.empty()) {
                    finalInput.tags.push_back(k.substr(4));
                }
                continue;
            }
            finalInput.metadata[k] = valStr;
        }
        auto finalCheck = yams::config::validateMetadataAgainstSchemas(finalInput);
        REQUIRE(finalCheck.has_value());
    }

    yams::config::clearSchemaProfilesCache();
}

TEST_CASE("DocumentService: KG-backed delete keeps MetadataRepository counters and caches in sync",
          "[document-service][kg][delete][cache]") {
    DocumentFixture fixture;

    auto kgStoreRes = yams::metadata::makeSqliteKnowledgeGraphStore(*fixture.pool_);
    REQUIRE(kgStoreRes.has_value());
    std::shared_ptr<KnowledgeGraphStore> kgStore = std::move(kgStoreRes).value();
    fixture.appContext_.kgStore = kgStore;
    fixture.metadataRepo_->setKnowledgeGraphStore(kgStore);
    fixture.documentService_ = makeDocumentService(fixture.appContext_);

    // Prime counters (matches daemon startup) and populate CorpusStats / path caches.
    fixture.metadataRepo_->initializeCounters();

    const auto initialCountRes = fixture.metadataRepo_->getDocumentCount();
    REQUIRE(initialCountRes.has_value());
    const auto initialStatsRes = fixture.metadataRepo_->getCorpusStats();
    REQUIRE(initialStatsRes.has_value());
    const int64_t baseCount = initialCountRes.value();
    const int64_t baseBytes = initialStatsRes.value().totalSizeBytes;

    const std::string payloadA = "kg-cache-sync-document-alpha-payload";
    const std::string payloadB = "kg-cache-sync-document-beta-payload-longer";

    StoreDocumentRequest reqA;
    reqA.name = "kg_sync/alpha.txt";
    reqA.content = payloadA;
    reqA.tags = {"alpha-tag"};
    auto storedA = fixture.documentService_->store(reqA);
    REQUIRE(storedA.has_value());

    StoreDocumentRequest reqB;
    reqB.name = "kg_sync/beta.txt";
    reqB.content = payloadB;
    reqB.tags = {"beta-tag"};
    auto storedB = fixture.documentService_->store(reqB);
    REQUIRE(storedB.has_value());

    // Populate caches before deletion.
    REQUIRE(
        fixture.metadataRepo_->findDocumentByExactPath("kg_sync/alpha.txt").value().has_value());
    auto statsBefore = fixture.metadataRepo_->getCorpusStats();
    REQUIRE(statsBefore.has_value());
    REQUIRE(statsBefore.value().docCount == baseCount + 2);
    REQUIRE(fixture.metadataRepo_->getCachedDocumentCount() ==
            static_cast<uint64_t>(baseCount + 2));
    REQUIRE(statsBefore.value().totalSizeBytes ==
            baseBytes + static_cast<int64_t>(payloadA.size() + payloadB.size()));

    // Delete alpha.txt through DocumentService with active kgStore.
    DeleteByNameRequest delReq;
    delReq.name = "kg_sync/alpha.txt";
    delReq.exactPathOnly = true;
    delReq.force = true;
    auto delRes = fixture.documentService_->deleteByName(delReq);
    REQUIRE(delRes.has_value());
    REQUIRE(delRes.value().errors.empty());
    REQUIRE(delRes.value().deleted.size() == 1);
    REQUIRE(delRes.value().deleted[0].deleted);

    // Immediately verify DB count, cached counter, CorpusStats, and exact path lookup.
    auto countAfter = fixture.metadataRepo_->getDocumentCount();
    REQUIRE(countAfter.has_value());
    CHECK(countAfter.value() == baseCount + 1);
    CHECK(fixture.metadataRepo_->getCachedDocumentCount() == static_cast<uint64_t>(baseCount + 1));

    auto statsAfter = fixture.metadataRepo_->getCorpusStats();
    REQUIRE(statsAfter.has_value());
    CHECK(statsAfter.value().docCount == baseCount + 1);
    CHECK(statsAfter.value().totalSizeBytes == baseBytes + static_cast<int64_t>(payloadB.size()));
    CHECK(statsAfter.value().docsWithTags == statsBefore.value().docsWithTags - 1);
    CHECK(statsAfter.value().tagCount == statsBefore.value().tagCount - 1);

    auto lookupAfter = fixture.metadataRepo_->findDocumentByExactPath("kg_sync/alpha.txt");
    REQUIRE(lookupAfter.has_value());
    CHECK_FALSE(lookupAfter.value().has_value());
}

TEST_CASE("Inline DocumentService::store uses storeBytes, warms VerifiedBlobCache, and retrieve "
          "respects deletion",
          "[app][document_service][store][retrieve][cache][catch2]") {
    DocumentFixture fixture;
    auto blobCache = std::make_shared<VerifiedBlobCache>(1024 * 1024, 64 * 1024);

    AppContext ctx;
    ctx.store = fixture.contentStore_;
    ctx.metadataRepo = fixture.metadataRepo_;
    ctx.metadataInsertWriter =
        std::make_shared<metadata::MetadataInsertWriter>(fixture.metadataRepo_);
    ctx.verifiedBlobCache = blobCache;
    auto svc = makeDocumentService(ctx);

    StoreDocumentRequest storeReq;
    storeReq.name = "inline_fast/hello.txt";
    storeReq.content = "inline direct storeBytes payload\nsecond line";
    storeReq.tags = {"fast"};
    auto stored = svc->store(storeReq);
    REQUIRE(stored.has_value());
    REQUIRE_FALSE(stored.value().hash.empty());

    // Inline store must warm VerifiedBlobCache after metadata commit succeeds.
    CHECK(blobCache->stats().entryCount == 1);
    CHECK(stored.value().bytesDeduped == 0);

    // Duplicate inline payload at a second path must deduplicate cleanly (bytesDeduped == size).
    StoreDocumentRequest dupReq;
    dupReq.name = "inline_fast/hello_dup.txt";
    dupReq.content = storeReq.content;
    auto dupStored = svc->store(dupReq);
    REQUIRE(dupStored.has_value());
    CHECK(dupStored.value().hash == stored.value().hash);
    CHECK(dupStored.value().bytesDeduped == storeReq.content.size());

    // Delete the duplicate alias first so the final delete removes the blob and evicts cache.
    DeleteByNameRequest delDup;
    delDup.name = "inline_fast/hello_dup.txt";
    delDup.exactPathOnly = true;
    delDup.force = true;
    REQUIRE(svc->deleteByName(delDup).has_value());

    // Uncompressed retrieve() must hit VerifiedBlobCache cleanly with exact bytes.
    RetrieveDocumentRequest getReq;
    getReq.hash = stored.value().hash;
    getReq.includeContent = true;
    auto got = svc->retrieve(getReq);
    REQUIRE(got.has_value());
    REQUIRE(got.value().document.has_value());
    REQUIRE(got.value().document->content.has_value());
    CHECK(*got.value().document->content == storeReq.content);
    CHECK(blobCache->stats().hits >= 1);

    // Deleting the final document must evict VerifiedBlobCache and report NotFound on retrieve().
    DeleteByNameRequest delReq;
    delReq.name = "inline_fast/hello.txt";
    delReq.exactPathOnly = true;
    delReq.force = true;
    auto delRes = svc->deleteByName(delReq);
    REQUIRE(delRes.has_value());
    CHECK_FALSE(blobCache->getEntry(stored.value().hash).has_value());

    auto gotAfterDelete = svc->retrieve(getReq);
    if (gotAfterDelete.has_value()) {
        CHECK_FALSE(gotAfterDelete.value().document.has_value());
    } else {
        CHECK(gotAfterDelete.error().code == ErrorCode::NotFound);
    }
}
