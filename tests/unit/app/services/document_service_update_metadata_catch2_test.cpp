#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>

#include <catch2/catch_test_macros.hpp>

#include <yams/api/content_store_builder.h>
#include <yams/app/services/factory.hpp>
#include <yams/app/services/services.hpp>
#include <yams/compat/unistd.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/migration.h>

namespace {

using namespace yams;
using namespace yams::app::services;
using namespace yams::metadata;
using namespace yams::api;

struct UpdateMetadataFixture {
    UpdateMetadataFixture() {
        auto pid = std::to_string(::getpid());
        auto timestamp =
            std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
        testDir = std::filesystem::temp_directory_path() /
                  ("document_update_metadata_test_" + pid + "_" + timestamp);
        std::filesystem::create_directories(testDir);

        dbPath = std::filesystem::absolute(testDir / "test.db");
        database = std::make_unique<Database>();
        REQUIRE(database->open(dbPath.string(), ConnectionMode::Create));

        ConnectionPoolConfig poolConfig;
        poolConfig.maxConnections = 4;
        pool = std::make_unique<ConnectionPool>(dbPath.string(), poolConfig);
        metadataRepo = std::make_shared<MetadataRepository>(*pool);

        MigrationManager mm(*database);
        REQUIRE(mm.initialize());
        mm.registerMigrations(YamsMetadataMigrations::getAllMigrations());
        REQUIRE(mm.migrate());

        ContentStoreBuilder builder;
        auto storeResult = builder.withStoragePath(testDir / "storage")
                               .withChunkSize(65536)
                               .withCompression(true)
                               .withDeduplication(true)
                               .build();
        REQUIRE(storeResult);
        auto& uniqueStore = storeResult.value();
        contentStore = std::shared_ptr<IContentStore>(
            const_cast<std::unique_ptr<IContentStore>&>(uniqueStore).release());

        appContext.store = contentStore;
        appContext.metadataRepo = metadataRepo;
        documentService = makeDocumentService(appContext);
        REQUIRE(documentService);

        auto docPath = testDir / "doc.txt";
        std::ofstream(docPath) << "hello update metadata";

        StoreDocumentRequest request;
        request.path = docPath.string();
        request.tags = {"test", "document"};
        auto stored = documentService->store(request);
        REQUIRE(stored);
        storedHash = stored.value().hash;
    }

    ~UpdateMetadataFixture() {
        documentService.reset();
        contentStore.reset();
        metadataRepo.reset();
        appContext = {};
        if (pool) {
            pool->shutdown();
            pool.reset();
        }
        if (database) {
            database->close();
            database.reset();
        }
        std::error_code ec;
        std::filesystem::remove_all(testDir, ec);
    }

    std::filesystem::path testDir;
    std::filesystem::path dbPath;
    std::unique_ptr<Database> database;
    std::unique_ptr<ConnectionPool> pool;
    std::shared_ptr<MetadataRepository> metadataRepo;
    std::shared_ptr<IContentStore> contentStore;
    AppContext appContext;
    std::shared_ptr<IDocumentService> documentService;
    std::string storedHash;
};

} // namespace

TEST_CASE("DocumentService atomic metadata updates preserve request-level counts",
          "[document][service][update]") {
    UpdateMetadataFixture fixture;

    UpdateMetadataRequest request;
    request.hash = fixture.storedHash;
    request.atomic = true;
    request.keyValues = {{"author", "alice"}};
    request.pairs = {"topic=systems", "topic=storage", "invalidpair"};
    request.addTags = {"fresh", "fresh"};

    auto result = fixture.documentService->updateMetadata(request);
    REQUIRE((result));
    REQUIRE((result.value().success));
    REQUIRE((result.value().documentId.has_value()));
    CHECK((result.value().updatesApplied == 3));
    CHECK((result.value().tagsAdded == 2));
    CHECK((result.value().tagsRemoved == 0));

    auto author = fixture.metadataRepo->getMetadata(*result.value().documentId, "author");
    REQUIRE((author));
    REQUIRE((author.value().has_value()));
    CHECK((author.value()->asString() == "alice"));

    auto topic = fixture.metadataRepo->getMetadata(*result.value().documentId, "topic");
    REQUIRE((topic));
    REQUIRE((topic.value().has_value()));
    CHECK((topic.value()->asString() == "storage"));

    auto tags = fixture.metadataRepo->getDocumentTags(*result.value().documentId);
    REQUIRE((tags));
    CHECK((std::find(tags.value().begin(), tags.value().end(), "fresh") != tags.value().end()));
}

TEST_CASE("DocumentService non-atomic metadata updates use batch-compatible semantics",
          "[document][service][update]") {
    UpdateMetadataFixture fixture;

    UpdateMetadataRequest request;
    request.hash = fixture.storedHash;
    request.atomic = false;
    request.keyValues = {{"author", "alice"}, {"category", "docs"}};
    request.pairs = {"topic=systems", "topic=storage", "invalidpair"};
    request.addTags = {"fresh", "fresh"};
    request.removeTags = {"test", "missing"};

    auto result = fixture.documentService->updateMetadata(request);
    REQUIRE((result));
    REQUIRE((result.value().success));
    REQUIRE((result.value().documentId.has_value()));
    CHECK((result.value().updatesApplied == 4));
    CHECK((result.value().tagsAdded == 2));
    CHECK((result.value().tagsRemoved == 1));

    const auto documentId = *result.value().documentId;
    auto author = fixture.metadataRepo->getMetadata(documentId, "author");
    REQUIRE((author));
    REQUIRE((author.value().has_value()));
    CHECK((author.value()->asString() == "alice"));

    auto category = fixture.metadataRepo->getMetadata(documentId, "category");
    REQUIRE((category));
    REQUIRE((category.value().has_value()));
    CHECK((category.value()->asString() == "docs"));

    auto topic = fixture.metadataRepo->getMetadata(documentId, "topic");
    REQUIRE((topic));
    REQUIRE((topic.value().has_value()));
    CHECK((topic.value()->asString() == "storage"));

    auto tags = fixture.metadataRepo->getDocumentTags(documentId);
    REQUIRE((tags));
    CHECK((std::find(tags.value().begin(), tags.value().end(), "fresh") != tags.value().end()));
    CHECK((std::find(tags.value().begin(), tags.value().end(), "test") == tags.value().end()));

    auto removedTag = fixture.metadataRepo->getMetadata(documentId, "tag:test");
    REQUIRE((removedTag));
    CHECK_FALSE((removedTag.value().has_value()));
}

TEST_CASE("DocumentService CAS store, TTL, expectMetadata, and latestPerName",
          "[document][service][cas][ttl][latest-per-name]") {
    UpdateMetadataFixture fixture;

    // 1. Store with expectHash="none" and ttlSeconds succeeds on fresh name
    StoreDocumentRequest createReq;
    createReq.content = "lease payload v1";
    createReq.name = "scratch/lease.md";
    createReq.metadata = {{"owner", "worker-1"}, {"state", "active"}};
    createReq.ttlSeconds = 600;
    createReq.expectHash = "none";

    auto v1 = fixture.documentService->store(createReq);
    REQUIRE(v1.has_value());
    REQUIRE_FALSE(v1.value().hash.empty());

    // 2. Second store with expectHash="none" conflicts with ErrorCode::Conflict
    StoreDocumentRequest dupReq = createReq;
    dupReq.content = "lease payload v1"; // same content (deduped)
    dupReq.metadata = {{"owner", "worker-2"}};
    auto dupRes = fixture.documentService->store(dupReq);
    REQUIRE_FALSE(dupRes.has_value());
    CHECK(dupRes.error().code == ErrorCode::Conflict);
    CHECK(dupRes.error().message.find(v1.value().hash) != std::string::npos);
    CHECK(dupRes.error().message.find("owner=worker-1") != std::string::npos);

    // Content must still exist in content store after deduped CAS conflict
    auto existsRes = fixture.contentStore->exists(v1.value().hash);
    REQUIRE(existsRes.has_value());
    CHECK(existsRes.value());

    // 3. Matching expectHash advances head to v2
    StoreDocumentRequest v2Req;
    v2Req.content = "lease payload v2";
    v2Req.name = "scratch/lease.md";
    v2Req.metadata = {{"owner", "worker-2"}, {"state", "claimed"}};
    v2Req.ttlSeconds = 600;
    v2Req.expectHash = v1.value().hash;

    auto v2 = fixture.documentService->store(v2Req);
    REQUIRE(v2.has_value());
    CHECK(v2.value().hash != v1.value().hash);

    // 4. list with latestPerName collapses versions at scratch/lease.md to 1 row (v2)
    ListDocumentsRequest listReq;
    listReq.pattern = "scratch/lease.md";
    listReq.latestPerName = true;
    auto listed = fixture.documentService->list(listReq);
    REQUIRE(listed.has_value());
    REQUIRE(listed.value().documents.size() == 1);
    CHECK(listed.value().documents[0].hash == v2.value().hash);

    // 5. updateMetadata with expectMetadata succeeds on match and conflicts on mismatch
    UpdateMetadataRequest casUpdateOk;
    casUpdateOk.hash = v2.value().hash;
    casUpdateOk.keyValues = {{"state", "done"}};
    casUpdateOk.expectMetadata = {{"state", "claimed"}, {"owner", "worker-2"}};
    auto updOk = fixture.documentService->updateMetadata(casUpdateOk);
    REQUIRE(updOk.has_value());

    UpdateMetadataRequest casUpdateConflict;
    casUpdateConflict.hash = v2.value().hash;
    casUpdateConflict.keyValues = {{"state", "reopened"}};
    casUpdateConflict.expectMetadata = {{"state", "claimed"}};
    auto updConflict = fixture.documentService->updateMetadata(casUpdateConflict);
    REQUIRE_FALSE(updConflict.has_value());
    CHECK(updConflict.error().code == ErrorCode::Conflict);
}

TEST_CASE("DocumentService deleteByName exactPathOnly returns NotFound without touching sibling "
          "basenames",
          "[document][service][delete][exact-path]") {
    UpdateMetadataFixture fixture;

    const auto dirA = fixture.testDir / "dirA";
    const auto dirB = fixture.testDir / "dirB";
    std::filesystem::create_directories(dirA);
    std::filesystem::create_directories(dirB);
    const auto fileA = dirA / "shared.txt";
    const auto fileB = dirB / "shared.txt";
    std::ofstream(fileA) << "sibling content A";
    std::ofstream(fileB) << "sibling content B";

    StoreDocumentRequest reqA;
    reqA.path = fileA.string();
    auto storedA = fixture.documentService->store(reqA);
    REQUIRE(storedA.has_value());

    StoreDocumentRequest reqB;
    reqB.path = fileB.string();
    auto storedB = fixture.documentService->store(reqB);
    REQUIRE(storedB.has_value());

    // Missing path with same basename must return NotFound and leave both siblings untouched.
    DeleteByNameRequest missingReq;
    missingReq.name = (fixture.testDir / "missingDir" / "shared.txt").string();
    missingReq.force = true;
    missingReq.exactPathOnly = true;
    auto missingRes = fixture.documentService->deleteByName(missingReq);
    REQUIRE_FALSE(missingRes.has_value());
    CHECK(missingRes.error().code == ErrorCode::NotFound);

    auto checkA = fixture.metadataRepo->findDocumentByExactPath(fileA.string());
    REQUIRE(checkA.has_value());
    CHECK(checkA.value().has_value());
    auto checkB = fixture.metadataRepo->findDocumentByExactPath(fileB.string());
    REQUIRE(checkB.has_value());
    CHECK(checkB.value().has_value());

    // Exact match deletes only fileA, leaving fileB intact.
    DeleteByNameRequest exactReq;
    exactReq.name = fileA.string();
    exactReq.force = true;
    exactReq.exactPathOnly = true;
    auto exactRes = fixture.documentService->deleteByName(exactReq);
    REQUIRE(exactRes.has_value());
    CHECK(exactRes.value().deleted.size() == 1);

    auto afterA = fixture.metadataRepo->findDocumentByExactPath(fileA.string());
    REQUIRE(afterA.has_value());
    CHECK_FALSE(afterA.value().has_value());
    auto afterB = fixture.metadataRepo->findDocumentByExactPath(fileB.string());
    REQUIRE(afterB.has_value());
    CHECK(afterB.value().has_value());
}

TEST_CASE("DocumentService deleteByName missing path selector with slash does not delete "
          "unrelated sibling basename",
          "[document][service][delete][safety]") {
    UpdateMetadataFixture fixture;

    const auto dirA = fixture.testDir / "dirA";
    const auto dirB = fixture.testDir / "dirB";
    std::filesystem::create_directories(dirA);
    std::filesystem::create_directories(dirB);
    const auto fileA = dirA / "notes.md";
    const auto fileB = dirB / "notes.md";
    std::ofstream(fileA) << "notes A";
    std::ofstream(fileB) << "notes B";

    StoreDocumentRequest reqA;
    reqA.path = fileA.string();
    REQUIRE(fixture.documentService->store(reqA).has_value());

    StoreDocumentRequest reqB;
    reqB.path = fileB.string();
    REQUIRE(fixture.documentService->store(reqB).has_value());

    // Even with exactPathOnly=false (default), a missing path containing '/' must NOT fall back
    // to basename/suffix matching and delete dirA/notes.md or dirB/notes.md.
    DeleteByNameRequest missingReq;
    missingReq.name = (fixture.testDir / "nonexistent" / "notes.md").string();
    missingReq.force = true;
    auto res = fixture.documentService->deleteByName(missingReq);
    if (res.has_value()) {
        CHECK(res.value().deleted.empty());
    } else {
        CHECK(res.error().code == ErrorCode::NotFound);
    }

    auto checkA = fixture.metadataRepo->findDocumentByExactPath(fileA.string());
    REQUIRE(checkA.has_value());
    CHECK(checkA.value().has_value());
    auto checkB = fixture.metadataRepo->findDocumentByExactPath(fileB.string());
    REQUIRE(checkB.has_value());
    CHECK(checkB.value().has_value());
}
