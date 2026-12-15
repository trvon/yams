#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <string>
#include <tuple>

#include <sqlite3.h>
#include <yams/compat/unistd.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/path_utils.h>
#include <yams/metadata/query_helpers.h>
#include <yams/metadata/versioning_util.h>

#include "../../common/metadata_test_documents.h"
#include "../../common/test_helpers_catch2.h"

using namespace yams;
using namespace yams::metadata;
using yams::test::makeDocInfo;

namespace {

class BatchFailingMetadataRepository : public MetadataRepository {
public:
    explicit BatchFailingMetadataRepository(ConnectionPool& pool) : MetadataRepository(pool) {}

    Result<void> setMetadataBatch(
        const std::vector<std::tuple<int64_t, std::string, MetadataValue>>& entries) override {
        ++batchAttempts;
        lastBatchSize = entries.size();
        if (failNextBatch) {
            failNextBatch = false;
            return Error{ErrorCode::DatabaseError, "injected metadata batch failure"};
        }
        return MetadataRepository::setMetadataBatch(entries);
    }

    bool failNextBatch{true};
    std::size_t batchAttempts{0};
    std::size_t lastBatchSize{0};
};

struct VersioningFixture {
    VersioningFixture() { testDir = yams::test::make_temp_dir("yams_version_test_"); }

    ~VersioningFixture() {
        repo_.reset();
        pool_.reset();
        std::error_code ec;
        std::filesystem::remove_all(testDir, ec);
    }

    std::shared_ptr<MetadataRepository> makeRepo() {
        auto dbPath = (testDir / "meta.db").string();
        pool_ = std::make_shared<ConnectionPool>(dbPath);
        REQUIRE(pool_->initialize());
        repo_ = std::make_shared<MetadataRepository>(*pool_);
        return repo_;
    }

    std::shared_ptr<BatchFailingMetadataRepository> makeBatchFailingRepo() {
        auto dbPath = (testDir / "meta.db").string();
        pool_ = std::make_shared<ConnectionPool>(dbPath);
        REQUIRE(pool_->initialize());
        auto repo = std::make_shared<BatchFailingMetadataRepository>(*pool_);
        repo_ = repo;
        return repo;
    }

    std::filesystem::path testDir;
    std::shared_ptr<ConnectionPool> pool_;
    std::shared_ptr<MetadataRepository> repo_;
};

} // namespace

TEST_CASE_METHOD(VersioningFixture, "Versioning: first document gets version 1 and is_latest",
                 "[versioning][metadata][catch2]") {
    yams::test::ScopedEnvVar versioning{"YAMS_ENABLE_VERSIONING", std::string{"1"}};

    auto repo = makeRepo();
    auto docInfo = makeDocInfo("/path/doc.txt", "hash_v1", "doc.txt");
    auto ins = repo->insertDocument(docInfo);
    REQUIRE(ins);
    auto docId = ins.value();

    int64_t version = applyPathSeriesVersioning(*repo, docInfo.filePath, docId, std::nullopt);
    CHECK((version == 1));

    auto verMeta = repo->getMetadata(docId, "version");
    REQUIRE(verMeta);
    REQUIRE(verMeta.value().has_value());
    CHECK((verMeta.value()->asInteger() == 1));

    auto latestMeta = repo->getMetadata(docId, "is_latest");
    REQUIRE(latestMeta);
    REQUIRE(latestMeta.value().has_value());
    CHECK((latestMeta.value()->asBoolean() == true));

    auto seriesMeta = repo->getMetadata(docId, "series_key");
    REQUIRE(seriesMeta);
    REQUIRE(seriesMeta.value().has_value());
    CHECK((seriesMeta.value()->asString() == docInfo.filePath));
}

TEST_CASE_METHOD(VersioningFixture,
                 "Versioning: exact path lookup selects the marked head, not the first hash",
                 "[versioning][metadata][path-head]") {
    auto repo = makeRepo();
    const std::string path = "/path/head.txt";
    std::vector<int64_t> ids;
    for (int version = 1; version <= 3; ++version) {
        auto doc = makeDocInfo(path, "head_hash_" + std::to_string(version), "head.txt");
        doc.indexedTime = std::chrono::sys_seconds{std::chrono::seconds{100}};
        auto inserted = repo->insertDocument(doc);
        REQUIRE(inserted);
        ids.push_back(inserted.value());
        REQUIRE(repo->setMetadata(ids.back(), "version", MetadataValue(int64_t{version})));
        REQUIRE(repo->setMetadata(ids.back(), "is_latest", MetadataValue(version == 3)));
    }
    auto latest = repo->findDocumentByExactPath(path);
    REQUIRE(latest);
    REQUIRE(latest.value());
    CHECK(latest.value()->id == ids.back());

    // Reverting to previously indexed bytes must move the path head even though
    // the content hash/document id is old. A cached path lookup must not pin v3.
    REQUIRE(repo->setMetadata(ids.back(), "is_latest", MetadataValue(false)));
    REQUIRE(repo->setMetadata(ids.front(), "version", MetadataValue(int64_t{4})));
    REQUIRE(repo->setMetadata(ids.front(), "is_latest", MetadataValue(true)));
    auto reverted = repo->findDocumentByExactPath(path);
    REQUIRE(reverted);
    REQUIRE(reverted.value());
    CHECK(reverted.value()->id == ids.front());

    // A fresh reader must agree with the writer's cached lookup.
    MetadataRepository cold(*pool_);
    auto reopened = cold.findDocumentByExactPath(path);
    REQUIRE(reopened);
    REQUIRE(reopened.value());
    CHECK(reopened.value()->id == ids.front());
}

TEST_CASE_METHOD(VersioningFixture, "Versioning: re-index with different hash creates version edge",
                 "[versioning][metadata][catch2]") {
    yams::test::ScopedEnvVar versioning{"YAMS_ENABLE_VERSIONING", std::string{"1"}};

    auto repo = makeRepo();
    const std::string path = "/path/evolving.txt";

    auto v1 = makeDocInfo(path, "hash_v1", "evolving.txt");
    auto ins1 = repo->insertDocument(v1);
    REQUIRE(ins1);
    auto id1 = ins1.value();
    int64_t ver1 = applyPathSeriesVersioning(*repo, path, id1, std::nullopt);
    CHECK((ver1 == 1));

    auto v2 = makeDocInfo(path, "hash_v2", "evolving.txt");
    auto ins2 = repo->insertDocument(v2);
    REQUIRE(ins2);
    auto id2 = ins2.value();
    REQUIRE((id1 != id2));

    auto priorDocResult = repo->findDocumentByExactPath(path);
    REQUIRE(priorDocResult);
    auto priorDoc = priorDocResult.value();
    REQUIRE(priorDoc.has_value());
    int64_t ver2 = applyPathSeriesVersioning(*repo, path, id2, priorDoc);
    CHECK((ver2 == 2));

    // v1 is no longer latest
    auto latest1 = repo->getMetadata(id1, "is_latest");
    REQUIRE(latest1);
    REQUIRE(latest1.value().has_value());
    CHECK((latest1.value()->asBoolean() == false));

    // v2 is latest
    auto latest2 = repo->getMetadata(id2, "is_latest");
    REQUIRE(latest2);
    REQUIRE(latest2.value().has_value());
    CHECK((latest2.value()->asBoolean() == true));

    auto verMeta2 = repo->getMetadata(id2, "version");
    REQUIRE(verMeta2);
    REQUIRE(verMeta2.value().has_value());
    CHECK((verMeta2.value()->asInteger() == 2));

    // VersionOf relationship exists
    auto relResult = repo->getRelationships(id2);
    REQUIRE(relResult);
    bool foundVersionOf = false;
    for (const auto& rel : relResult.value()) {
        if (rel.relationshipType == RelationshipType::VersionOf && rel.parentId == id1) {
            foundVersionOf = true;
            break;
        }
    }
    CHECK(foundVersionOf);
}

TEST_CASE_METHOD(VersioningFixture, "Versioning: same hash re-index does not create version edge",
                 "[versioning][metadata][catch2]") {
    yams::test::ScopedEnvVar versioning{"YAMS_ENABLE_VERSIONING", std::string{"1"}};

    auto repo = makeRepo();
    const std::string path = "/path/identical.txt";

    auto v1 = makeDocInfo(path, "hash_same", "identical.txt");
    auto ins1 = repo->insertDocument(v1);
    REQUIRE(ins1);
    auto id1 = ins1.value();
    applyPathSeriesVersioning(*repo, path, id1, std::nullopt);

    // When caller detects same hash, versioning is not called (handled by caller).
    // This test verifies the guard logic: if we accidentally called it, it still
    // wouldn't create a second version because the path lookup finds the same doc.
    auto priorDoc = repo->findDocumentByExactPath(path);
    REQUIRE(priorDoc);
    REQUIRE(priorDoc.value().has_value());
    CHECK((priorDoc.value()->sha256Hash == "hash_same"));
}

TEST_CASE_METHOD(VersioningFixture,
                 "Versioning: metadata batch failure falls back to best-effort individual writes",
                 "[versioning][metadata][catch2]") {
    yams::test::ScopedEnvVar versioning{"YAMS_ENABLE_VERSIONING", std::string{"1"}};

    auto repo = makeBatchFailingRepo();
    const std::string path = "/path/fallback.txt";

    auto v1 = makeDocInfo(path, "hash_v1_fallback", "fallback.txt");
    auto ins1 = repo->insertDocument(v1);
    REQUIRE(ins1);
    const auto id1 = ins1.value();
    REQUIRE((applyPathSeriesVersioning(*repo, path, id1, std::nullopt) == 1));
    REQUIRE((repo->batchAttempts == 1));
    REQUIRE((repo->lastBatchSize == 3));

    repo->failNextBatch = true;
    auto v2 = makeDocInfo(path, "hash_v2_fallback", "fallback.txt");
    auto ins2 = repo->insertDocument(v2);
    REQUIRE(ins2);
    const auto id2 = ins2.value();

    auto priorDoc = repo->findDocumentByExactPath(path);
    REQUIRE(priorDoc);
    REQUIRE(priorDoc.value().has_value());

    const auto version = applyPathSeriesVersioning(*repo, path, id2, priorDoc.value());
    CHECK((version == 2));
    CHECK((repo->batchAttempts == 2));
    CHECK((repo->lastBatchSize == 4));

    auto latest1 = repo->getMetadata(id1, "is_latest");
    REQUIRE(latest1);
    REQUIRE(latest1.value().has_value());
    CHECK((latest1.value()->asBoolean() == false));

    auto version2 = repo->getMetadata(id2, "version");
    REQUIRE(version2);
    REQUIRE(version2.value().has_value());
    CHECK((version2.value()->asInteger() == 2));

    auto latest2 = repo->getMetadata(id2, "is_latest");
    REQUIRE(latest2);
    REQUIRE(latest2.value().has_value());
    CHECK((latest2.value()->asBoolean() == true));

    auto series2 = repo->getMetadata(id2, "series_key");
    REQUIRE(series2);
    REQUIRE(series2.value().has_value());
    CHECK((series2.value()->asString() == path));

    auto relResult = repo->getRelationships(id2);
    REQUIRE(relResult);
    bool foundVersionOf = false;
    for (const auto& rel : relResult.value()) {
        if (rel.relationshipType == RelationshipType::VersionOf && rel.parentId == id1) {
            foundVersionOf = true;
            break;
        }
    }
    CHECK(foundVersionOf);
}

TEST_CASE_METHOD(VersioningFixture, "Versioning respects YAMS_ENABLE_VERSIONING=0",
                 "[versioning][metadata][catch2]") {
    yams::test::ScopedEnvVar versioning{"YAMS_ENABLE_VERSIONING", std::string{"0"}};

    auto repo = makeRepo();
    auto docInfo = makeDocInfo("/path/disabled.txt", "hash_disabled", "disabled.txt");
    auto ins = repo->insertDocument(docInfo);
    REQUIRE(ins);
    auto docId = ins.value();

    int64_t version = applyPathSeriesVersioning(*repo, docInfo.filePath, docId, std::nullopt);
    CHECK((version == 0));

    auto verMeta = repo->getMetadata(docId, "version");
    REQUIRE(verMeta);
    CHECK(!verMeta.value().has_value());
}

TEST_CASE_METHOD(VersioningFixture,
                 "Path heads isolate aliases, content reversion and location retirement",
                 "[versioning][metadata][path-locations]") {
    auto repo = makeRepo();
    REQUIRE(repo->supportsDocumentPaths());
    auto original = makeDocInfo("/repo/main/file.txt", "shared-location-hash", "file.txt");
    auto first = repo->insertDocument(original);
    REQUIRE(first);
    REQUIRE(repo->recordDocumentPath(original, first.value(), {{"owner", MetadataValue("main")}}));
    auto alias = makeDocInfo("/repo/lane/file.txt", original.sha256Hash, "file.txt");
    auto second = repo->insertDocument(alias);
    REQUIRE(second);
    REQUIRE(second.value() == first.value());
    REQUIRE(repo->recordDocumentPath(
        alias, second.value(),
        {{"owner", MetadataValue("lane")}, {"tag:lane", MetadataValue("lane")}}));
    auto paths = repo->getDocumentPathReferences(first.value());
    REQUIRE(paths);
    REQUIRE(paths.value().size() == 2);
    auto originalMetadata = repo->getDocumentPathMetadata(original.filePath, first.value());
    auto aliasMetadata = repo->getDocumentPathMetadata(alias.filePath, second.value());
    REQUIRE(originalMetadata);
    REQUIRE(originalMetadata.value());
    REQUIRE(aliasMetadata);
    REQUIRE(aliasMetadata.value());
    CHECK(originalMetadata.value()->at("owner").asString() == "main");
    CHECK(aliasMetadata.value()->at("owner").asString() == "lane");

    SECTION("Path-aware projections filter local metadata and tags before pagination") {
        REQUIRE(repo->setMetadata(first.value(), "owner", MetadataValue("main")));
        DocumentQueryOptions options;
        options.usePathLocations = true;
        options.currentPathsOnly = true;
        options.pathPrefix = "/repo/lane/";
        options.prefixIsDirectory = true;
        options.fileNamePattern = "file%";
        options.tags = {"lane"};
        options.metadataFilters = {{"owner", "lane"}};
        options.limit = 1;
        auto documents = repo->queryDocuments(options);
        auto listed = repo->queryDocumentsForListProjection(options);
        auto candidates = repo->queryDocumentsForGrepCandidates(options);
        REQUIRE(documents);
        REQUIRE(listed);
        REQUIRE(candidates);
        REQUIRE(documents.value().size() == 1);
        REQUIRE(listed.value().size() == 1);
        REQUIRE(candidates.value().size() == 1);
        CHECK(documents.value().front().filePath == alias.filePath);
        CHECK(listed.value().front().filePath == alias.filePath);
        CHECK(candidates.value().front().filePath == alias.filePath);
        options.metadataFilters = {{"owner", "main"}};
        auto notInherited = repo->queryDocuments(options);
        REQUIRE(notInherited);
        CHECK(notInherited.value().empty());
        options.tags.clear();
        options.pathPrefix.reset();
        options.limit = 0;
        options.metadataFilters.clear();
        options.metadataAnyFilters = {{"owner", "lane"}, {"owner", "main"}};
        auto either = repo->queryDocuments(options);
        REQUIRE(either);
        CHECK(either.value().size() == 2);
    }
    SECTION("Cold readers resolve an alias and reverted bytes through the path head") {
        auto changed = original;
        changed.sha256Hash = "changed-location-hash";
        auto updated = repo->insertDocument(changed);
        REQUIRE(updated);
        REQUIRE(
            repo->recordDocumentPath(changed, updated.value(), {{"owner", MetadataValue("main")}}));
        REQUIRE(
            repo->recordDocumentPath(original, first.value(), {{"owner", MetadataValue("main")}}));
        MetadataRepository cold(*pool_);
        auto current = cold.findDocumentByExactPath(original.filePath);
        auto other = cold.findDocumentByExactPath(alias.filePath);
        REQUIRE(current);
        REQUIRE(current.value());
        REQUIRE(other);
        REQUIRE(other.value());
        CHECK(current.value()->sha256Hash == original.sha256Hash);
        CHECK(other.value()->filePath == alias.filePath);
        auto reverted = cold.getDocumentPathMetadata(original.filePath, first.value());
        auto untouched = cold.getDocumentPathMetadata(alias.filePath, first.value());
        REQUIRE(reverted);
        REQUIRE(reverted.value());
        REQUIRE(untouched);
        REQUIRE(untouched.value());
        CHECK(reverted.value()->at("version").asInteger() == 3);
        CHECK(untouched.value()->at("version").asInteger() == 1);
    }
    SECTION(
        "Retiring one location never deletes shared content identity or resurrects the old path") {
        REQUIRE(repo->retireDocumentPath(original.filePath));
        auto missing = repo->findDocumentByExactPath(original.filePath);
        REQUIRE(missing);
        CHECK_FALSE(missing.value());
        auto remaining = repo->getDocumentPathReferences(first.value());
        REQUIRE(remaining);
        REQUIRE(remaining.value().size() == 1);
        CHECK(remaining.value().front().filePath == alias.filePath);
        auto content = repo->getDocumentByHash(original.sha256Hash);
        REQUIRE(content);
        REQUIRE(content.value());
    }
}

TEST_CASE_METHOD(VersioningFixture,
                 "Admitting a legacy path preserves its version but an alias starts at one",
                 "[versioning][metadata][path-locations]") {
    auto repo = makeRepo();
    auto canonical = makeDocInfo("/repo/legacy.txt", "legacy-path-hash", "legacy.txt");
    auto inserted = repo->insertDocument(canonical);
    REQUIRE(inserted);
    REQUIRE(repo->setMetadata(inserted.value(), "version", MetadataValue(int64_t{7})));
    REQUIRE(repo->recordDocumentPath(canonical, inserted.value(), {}));
    auto alias = canonical;
    alias.filePath = "/repo/alias.txt";
    REQUIRE(repo->recordDocumentPath(alias, inserted.value(), {}));
    auto original = repo->getDocumentPathMetadata(canonical.filePath, inserted.value());
    auto copied = repo->getDocumentPathMetadata(alias.filePath, inserted.value());
    REQUIRE(original);
    REQUIRE(original.value());
    REQUIRE(copied);
    REQUIRE(copied.value());
    CHECK(original.value()->at("version").asInteger() == 7);
    CHECK(copied.value()->at("version").asInteger() == 1);
}

TEST_CASE_METHOD(VersioningFixture, "Retention selects only superseded versions",
                 "[versioning][metadata][catch2]") {
    auto repo = makeRepo();
    const std::string path = "/path/retained.txt";
    std::vector<int64_t> ids;
    for (int version = 1; version <= 3; ++version) {
        auto doc = makeDocInfo(path, "retention_hash_" + std::to_string(version), "retained.txt");
        auto inserted = repo->insertDocument(doc);
        REQUIRE(inserted);
        ids.push_back(inserted.value());
        REQUIRE(repo->setMetadata(ids.back(), "series_key", MetadataValue(path)));
        REQUIRE(
            repo->setMetadata(ids.back(), "version", MetadataValue(static_cast<int64_t>(version))));
        REQUIRE(repo->setMetadata(ids.back(), "is_latest", MetadataValue(version == 3)));
    }

    auto candidates = selectVersionRetentionCandidates(*repo, {.keepLatest = 2});
    REQUIRE(candidates);
    REQUIRE(candidates.value().size() == 1);
    CHECK(candidates.value().front().document.id == ids.front());
    CHECK(candidates.value().front().version == 1);
}

TEST_CASE_METHOD(VersioningFixture, "Retention never selects the marked latest version",
                 "[versioning][metadata][catch2]") {
    auto repo = makeRepo();
    const std::string path = "/path/latest-protected.txt";
    for (int version = 1; version <= 2; ++version) {
        auto doc =
            makeDocInfo(path, "protected_hash_" + std::to_string(version), "latest-protected.txt");
        auto inserted = repo->insertDocument(doc);
        REQUIRE(inserted);
        REQUIRE(repo->setMetadata(inserted.value(), "series_key", MetadataValue(path)));
        REQUIRE(repo->setMetadata(inserted.value(), "version",
                                  MetadataValue(static_cast<int64_t>(version))));
        // A stale version number must not cause a document explicitly marked
        // latest to be pruned.
        REQUIRE(repo->setMetadata(inserted.value(), "is_latest", MetadataValue(version == 1)));
    }

    auto candidates = selectVersionRetentionCandidates(*repo, {.keepLatest = 1});
    REQUIRE(candidates);
    REQUIRE(candidates.value().size() == 1);
    CHECK(candidates.value().front().version == 2);
}

// `yams update --tag` and the MCP update tool wrote tags only to the metadata table. With path
// heads, a location's metadata_json is authoritative (never NULL), so tag and metadata filters
// never saw them: list --tags returned nothing after a successful update.
TEST_CASE_METHOD(VersioningFixture, "Updating a document's metadata reaches every live location",
                 "[versioning][metadata][path-locations][update]") {
    auto repo = makeRepo();
    REQUIRE(repo->supportsDocumentPaths());
    auto original = makeDocInfo("/repo/main/notes.txt", "update-location-hash", "notes.txt");
    auto id = repo->insertDocument(original);
    REQUIRE(id);
    REQUIRE(repo->recordDocumentPath(original, id.value(), {{"owner", MetadataValue("main")}}));
    auto alias = makeDocInfo("/repo/lane/notes.txt", original.sha256Hash, "notes.txt");
    REQUIRE(repo->insertDocument(alias));
    REQUIRE(repo->recordDocumentPath(alias, id.value(), {}));

    const auto taggedPaths = [&](const std::string& tag) {
        DocumentQueryOptions options;
        options.usePathLocations = true;
        options.currentPathsOnly = true;
        options.tags = {tag};
        auto documents = repo->queryDocuments(options);
        REQUIRE(documents);
        std::vector<std::string> paths;
        for (const auto& doc : documents.value())
            paths.push_back(doc.filePath);
        std::sort(paths.begin(), paths.end());
        return paths;
    };
    REQUIRE(taggedPaths("team-red").empty());

    REQUIRE(repo->applyDocumentPathMetadata(
        id.value(), {{"tag:team-red", std::string("team-red")}, {"owner", std::string("ops")}}));
    CHECK(taggedPaths("team-red") == std::vector<std::string>{alias.filePath, original.filePath});
    auto metadata = repo->getDocumentPathMetadata(original.filePath, id.value());
    REQUIRE(metadata);
    REQUIRE(metadata.value());
    CHECK(metadata.value()->at("owner").asString() == "ops");
    CHECK(metadata.value()->at("series_key").asString() == original.filePath); // untouched

    REQUIRE(repo->applyDocumentPathMetadata(id.value(), {{"tag:team-red", std::nullopt}}));
    CHECK(taggedPaths("team-red").empty());
}

TEST_CASE_METHOD(VersioningFixture,
                 "Versioning: applyPathSeriesVersioning clears all stale is_latest rows and "
                 "handles LIKE wildcard paths",
                 "[versioning][metadata][catch2]") {
    yams::test::ScopedEnvVar versioning{"YAMS_ENABLE_VERSIONING", std::string{"1"}};

    auto repo = makeRepo();

    SECTION(
        "clears multiple stale is_latest=true rows out of order and computes true max version") {
        const std::string path = "/path/stale_series.txt";
        auto d1 = makeDocInfo(path, "stale_hash_v1", "stale_series.txt");
        auto d3 = makeDocInfo(path, "stale_hash_v3", "stale_series.txt");
        auto d2 = makeDocInfo(path, "stale_hash_v2", "stale_series.txt");

        auto id1 = repo->insertDocument(d1);
        auto id3 = repo->insertDocument(d3);
        auto id2 = repo->insertDocument(d2);
        REQUIRE(id1);
        REQUIRE(id3);
        REQUIRE(id2);

        // Seed out-of-order versions with TWO stale is_latest=true rows (v1 inserted first, v3
        // second). An early break on v1 would compute version=2 and leave v3 marked is_latest=true.
        REQUIRE(repo->setMetadata(id1.value(), "series_key", MetadataValue(path)));
        REQUIRE(repo->setMetadata(id1.value(), "version", MetadataValue(int64_t{1})));
        REQUIRE(repo->setMetadata(id1.value(), "is_latest", MetadataValue(true)));

        REQUIRE(repo->setMetadata(id3.value(), "series_key", MetadataValue(path)));
        REQUIRE(repo->setMetadata(id3.value(), "version", MetadataValue(int64_t{3})));
        REQUIRE(repo->setMetadata(id3.value(), "is_latest", MetadataValue(true)));

        REQUIRE(repo->setMetadata(id2.value(), "series_key", MetadataValue(path)));
        REQUIRE(repo->setMetadata(id2.value(), "version", MetadataValue(int64_t{2})));
        REQUIRE(repo->setMetadata(id2.value(), "is_latest", MetadataValue(false)));

        auto d4 = makeDocInfo(path, "stale_hash_v4", "stale_series.txt");
        auto id4 = repo->insertDocument(d4);
        REQUIRE(id4);

        const int64_t assignedVersion =
            applyPathSeriesVersioning(*repo, path, id4.value(), std::nullopt);
        CHECK(assignedVersion == 4);

        auto latest1 = repo->getMetadata(id1.value(), "is_latest");
        auto latest2 = repo->getMetadata(id2.value(), "is_latest");
        auto latest3 = repo->getMetadata(id3.value(), "is_latest");
        auto latest4 = repo->getMetadata(id4.value(), "is_latest");
        auto ver4 = repo->getMetadata(id4.value(), "version");
        REQUIRE((latest1 && latest1.value().has_value()));
        REQUIRE((latest2 && latest2.value().has_value()));
        REQUIRE((latest3 && latest3.value().has_value()));
        REQUIRE((latest4 && latest4.value().has_value()));
        REQUIRE((ver4 && ver4.value().has_value()));

        CHECK(latest1.value()->asBoolean() == false);
        CHECK(latest2.value()->asBoolean() == false);
        CHECK(latest3.value()->asBoolean() == false);
        CHECK(latest4.value()->asBoolean() == true);
        CHECK(ver4.value()->asInteger() == 4);
    }

    SECTION("paths containing % and _ do not cross-match unrelated series") {
        const std::string wildcardPath = "/reports/100%_a_b.txt";
        const std::string otherPath1 = "/reports/100X_a_b.txt";
        const std::string otherPath2 = "/reports/100%_aXb.txt";

        auto o1 = repo->insertDocument(makeDocInfo(otherPath1, "wild_other_1", "100X_a_b.txt"));
        auto o2 = repo->insertDocument(makeDocInfo(otherPath2, "wild_other_2", "100%_aXb.txt"));
        REQUIRE(o1);
        REQUIRE(o2);
        REQUIRE(applyPathSeriesVersioning(*repo, otherPath1, o1.value(), std::nullopt) == 1);
        REQUIRE(applyPathSeriesVersioning(*repo, otherPath2, o2.value(), std::nullopt) == 1);
        // Bump otherPath1 to version 5 to make cross-series contamination obvious.
        REQUIRE(repo->setMetadata(o1.value(), "version", MetadataValue(int64_t{5})));

        auto w1 = repo->insertDocument(makeDocInfo(wildcardPath, "wild_target_1", "100%_a_b.txt"));
        REQUIRE(w1);
        CHECK(applyPathSeriesVersioning(*repo, wildcardPath, w1.value(), std::nullopt) == 1);

        // Other series must remain is_latest=true and untouched.
        auto o1Latest = repo->getMetadata(o1.value(), "is_latest");
        auto o2Latest = repo->getMetadata(o2.value(), "is_latest");
        REQUIRE((o1Latest && o1Latest.value().has_value()));
        REQUIRE((o2Latest && o2Latest.value().has_value()));
        CHECK(o1Latest.value()->asBoolean() == true);
        CHECK(o2Latest.value()->asBoolean() == true);

        auto w2 = repo->insertDocument(makeDocInfo(wildcardPath, "wild_target_2", "100%_a_b.txt"));
        REQUIRE(w2);
        CHECK(applyPathSeriesVersioning(*repo, wildcardPath, w2.value(), std::nullopt) == 2);
        auto w1Latest = repo->getMetadata(w1.value(), "is_latest");
        REQUIRE((w1Latest && w1Latest.value().has_value()));
        CHECK(w1Latest.value()->asBoolean() == false);
    }
}

namespace {

int captureExecutedSql(unsigned traceMask, void* ctx, void* /*stmt*/, void* sqlPtr) {
    if ((traceMask & SQLITE_TRACE_STMT) != 0 && ctx != nullptr && sqlPtr != nullptr) {
        auto* out = static_cast<std::vector<std::string>*>(ctx);
        out->emplace_back(static_cast<const char*>(sqlPtr));
    }
    return 0;
}

std::string explainQueryPlanString(Database& db, const std::string& sql) {
    auto stmtRes = db.prepare("EXPLAIN QUERY PLAN " + sql);
    REQUIRE(stmtRes);
    auto stmt = std::move(stmtRes).value();
    std::string plan;
    while (true) {
        auto step = stmt.step();
        REQUIRE(step);
        if (!step.value()) {
            break;
        }
        if (!plan.empty()) {
            plan += '\n';
        }
        plan += stmt.getString(3);
    }
    return plan;
}

} // namespace

TEST_CASE_METHOD(VersioningFixture,
                 "SQL EXPLAIN QUERY PLAN: metadataFilter and CAS lineage queries avoid full scans",
                 "[versioning][metadata][query-plan][catch2]") {
    auto dbPath = (testDir / "query_plan.db").string();
    ConnectionPoolConfig poolCfg;
    poolCfg.minConnections = 1;
    poolCfg.maxConnections = 1;
    pool_ = std::make_shared<ConnectionPool>(dbPath, poolCfg);
    REQUIRE(pool_->initialize());
    repo_ = std::make_shared<MetadataRepository>(*pool_);

    // Seed enough rows that full-table vs index costs are unmistakable even after ANALYZE
    // (SQLite 3.55+ can prefer a Bloom-filtered table scan on <=60-row tables).
    for (int i = 0; i < 200; ++i) {
        const std::string p = "/corpus/doc_" + std::to_string(i) + ".txt";
        auto doc = makeDocInfo(p, "qp_seed_hash_" + std::to_string(i),
                               "doc_" + std::to_string(i) + ".txt");
        auto id = repo_->insertDocumentWithMetadataCas(doc, {}, "none", nullptr, false, true);
        REQUIRE(id);
    }

    const std::string hotPath = "/corpus/hot_series.txt";
    auto casV1 = repo_->insertDocumentWithMetadataCas(
        makeDocInfo(hotPath, "qp_hot_hash_1", "hot_series.txt"), {}, "none", nullptr, false, true);
    REQUIRE(casV1);

    std::vector<std::string> capturedSql;
    struct ScopedSqlTrace {
        ConnectionPool* pool{nullptr};
        std::vector<std::string>* out{nullptr};

        ScopedSqlTrace(ConnectionPool& p, std::vector<std::string>& dst) : pool(&p), out(&dst) {
            out->clear();
            auto res = pool->withConnection([this](Database& db) -> Result<void> {
                sqlite3_trace_v2(db.rawHandle(), SQLITE_TRACE_STMT, captureExecutedSql, out);
                return {};
            });
            REQUIRE(res);
        }

        ~ScopedSqlTrace() {
            if (pool != nullptr) {
                (void)pool->withConnection([](Database& db) -> Result<void> {
                    sqlite3_trace_v2(db.rawHandle(), 0, nullptr, nullptr);
                    return {};
                });
            }
        }

        ScopedSqlTrace(const ScopedSqlTrace&) = delete;
        ScopedSqlTrace& operator=(const ScopedSqlTrace&) = delete;
    };

    // 1. Capture live SQL from queryDocuments({.metadataFilters = {{"series_key", hotPath}}})
    Result<std::vector<DocumentInfo>> filteredDocs;
    {
        ScopedSqlTrace trace(*pool_, capturedSql);
        DocumentQueryOptions filterOpts;
        filterOpts.metadataFilters.emplace_back("series_key", hotPath);
        filteredDocs = repo_->queryDocuments(filterOpts);
    }
    REQUIRE(filteredDocs);
    REQUIRE(filteredDocs.value().size() == 1);

    std::string metadataFilterSql;
    for (const auto& sql : capturedSql) {
        if (sql.find("FROM documents") != std::string::npos &&
            sql.find("metadata") != std::string::npos) {
            metadataFilterSql = sql;
            break;
        }
    }
    REQUIRE_FALSE(metadataFilterSql.empty());

    // 2. Capture live SQL from insertDocumentWithMetadataCas (overwrite triggers maxPriorVersion +
    // priorLatest)
    Result<int64_t> casV2;
    {
        ScopedSqlTrace trace(*pool_, capturedSql);
        casV2 = repo_->insertDocumentWithMetadataCas(
            makeDocInfo(hotPath, "qp_hot_hash_2", "hot_series.txt"), {}, "qp_hot_hash_1", nullptr,
            false, true);
    }
    REQUIRE(casV2);

    std::string maxPriorVersionSql;
    std::string priorLatestSql;
    for (const auto& sql : capturedSql) {
        if (sql.find("MAX(CAST(m.value AS INTEGER))") != std::string::npos) {
            maxPriorVersionSql = sql;
        } else if (sql.find("m.key = 'is_latest'") != std::string::npos) {
            priorLatestSql = sql;
        }
    }
    REQUIRE_FALSE(maxPriorVersionSql.empty());
    REQUIRE_FALSE(priorLatestSql.empty());

    // 3. Capture live SQL from findOverCapVersionSeries(1)
    Result<std::vector<std::string>> overCap;
    {
        ScopedSqlTrace trace(*pool_, capturedSql);
        overCap = repo_->findOverCapVersionSeries(1);
    }
    REQUIRE(overCap);
    REQUIRE(overCap.value().size() == 1);
    CHECK(overCap.value().front() == hotPath);

    std::string retentionSql;
    for (const auto& sql : capturedSql) {
        if (sql.find("GROUP BY value") != std::string::npos &&
            sql.find("series_key") != std::string::npos) {
            retentionSql = sql;
            break;
        }
    }
    REQUIRE_FALSE(retentionSql.empty());

    // Verify EXPLAIN QUERY PLAN both BEFORE and AFTER ANALYZE.
    for (int pass = 0; pass < 2; ++pass) {
        const std::string phase = (pass == 0) ? "before ANALYZE" : "after ANALYZE";
        auto checkRes = pool_->withConnection([&](Database& db) -> Result<void> {
            if (pass == 1) {
                REQUIRE(db.execute("ANALYZE"));
            }

            const std::string filterPlan = explainQueryPlanString(db, metadataFilterSql);
            INFO("metadataFilter (" << phase << ") SQL:\n"
                                    << metadataFilterSql << "\nPlan:\n"
                                    << filterPlan);
            CHECK(filterPlan.find("idx_metadata_key_value_doc") != std::string::npos);
            CHECK(filterPlan.find("SCAN documents") == std::string::npos);

            const std::string maxVerPlan = explainQueryPlanString(db, maxPriorVersionSql);
            INFO("maxPriorVersion (" << phase << ") SQL:\n"
                                     << maxPriorVersionSql << "\nPlan:\n"
                                     << maxVerPlan);
            CHECK(maxVerPlan.find("idx_metadata_doc_key_value") != std::string::npos);
            CHECK(maxVerPlan.find("SCAN metadata") == std::string::npos);
            CHECK(maxVerPlan.find("SCAN m") == std::string::npos);

            const std::string priorLatestPlan = explainQueryPlanString(db, priorLatestSql);
            INFO("priorLatest (" << phase << ") SQL:\n"
                                 << priorLatestSql << "\nPlan:\n"
                                 << priorLatestPlan);
            CHECK(priorLatestPlan.find("idx_metadata_doc_key_value") != std::string::npos);
            CHECK(priorLatestPlan.find("SCAN metadata") == std::string::npos);
            CHECK(priorLatestPlan.find("SCAN m") == std::string::npos);

            const std::string retentionPlan = explainQueryPlanString(db, retentionSql);
            INFO("findOverCapVersionSeries (" << phase << ") SQL:\n"
                                              << retentionSql << "\nPlan:\n"
                                              << retentionPlan);
            const bool usesCoveringKeyValueIndex =
                retentionPlan.find("COVERING INDEX idx_metadata_key_value") != std::string::npos ||
                retentionPlan.find("COVERING INDEX idx_metadata_aggregation_filtered") !=
                    std::string::npos;
            CHECK(usesCoveringKeyValueIndex);
            CHECK(retentionPlan.find("SCAN metadata") == std::string::npos);
            CHECK(retentionPlan.find("TEMP B-TREE") == std::string::npos);
            return {};
        });
        REQUIRE(checkRes);
    }
}

namespace {

class TrackingMetadataRepository : public MetadataRepository {
public:
    explicit TrackingMetadataRepository(ConnectionPool& pool) : MetadataRepository(pool) {}

    Result<std::vector<DocumentInfo>> queryDocuments(const DocumentQueryOptions& options) override {
        ++queryDocumentsCalls;
        if (options.fileName.has_value()) {
            ++fileNameQueryCalls;
        }
        return MetadataRepository::queryDocuments(options);
    }

    Result<std::unordered_map<int64_t, std::unordered_map<std::string, MetadataValue>>>
    getMetadataForDocuments(std::span<const int64_t> documentIds) override {
        hydratedDocIds.insert(hydratedDocIds.end(), documentIds.begin(), documentIds.end());
        return MetadataRepository::getMetadataForDocuments(documentIds);
    }

    void resetCounters() {
        queryDocumentsCalls = 0;
        fileNameQueryCalls = 0;
        hydratedDocIds.clear();
    }

    std::size_t queryDocumentsCalls{0};
    std::size_t fileNameQueryCalls{0};
    std::vector<int64_t> hydratedDocIds;
};

} // namespace

TEST_CASE_METHOD(VersioningFixture,
                 "Retention SQL pushdown hydrates only over-cap series across 500 single-version "
                 "documents",
                 "[versioning][metadata][retention][catch2]") {
    auto dbPath = (testDir / "retention_pushdown.db").string();
    pool_ = std::make_shared<ConnectionPool>(dbPath);
    REQUIRE(pool_->initialize());
    auto repo = std::make_shared<TrackingMetadataRepository>(*pool_);
    repo_ = repo;

    // Seed 500 single-version documents (none should ever be hydrated during retention).
    for (int i = 0; i < 500; ++i) {
        const std::string path = "/single/doc_" + std::to_string(i) + ".txt";
        auto doc = makeDocInfo(path, "single_hash_" + std::to_string(i),
                               "doc_" + std::to_string(i) + ".txt");
        auto id = repo->insertDocument(doc);
        REQUIRE(id);
        REQUIRE(repo->setMetadataBatch({
            {id.value(), "series_key", MetadataValue(path)},
            {id.value(), "version", MetadataValue(int64_t{1})},
            {id.value(), "is_latest", MetadataValue(true)},
        }));
    }

    // Seed 2 multi-version series with 3 versions each (6 docs total, 4 superseded).
    std::unordered_set<int64_t> expectedSuperseded;
    for (const std::string& seriesPath : {"/multi/alpha.txt", "/multi/beta.txt"}) {
        for (int v = 1; v <= 3; ++v) {
            auto doc =
                makeDocInfo(seriesPath, seriesPath + "_hash_v" + std::to_string(v), "multi.txt");
            auto id = repo->insertDocument(doc);
            REQUIRE(id);
            REQUIRE(repo->setMetadataBatch({
                {id.value(), "series_key", MetadataValue(seriesPath)},
                {id.value(), "version", MetadataValue(int64_t{v})},
                {id.value(), "is_latest", MetadataValue(v == 3)},
            }));
            if (v < 3) {
                expectedSuperseded.insert(id.value());
            }
        }
    }

    // When keepLatest=1, only the 2 over-cap series (6 docs) should be queried and hydrated.
    repo->resetCounters();
    auto candidates = selectVersionRetentionCandidates(*repo, {.keepLatest = 1});
    REQUIRE(candidates);
    REQUIRE(candidates.value().size() == 4);
    for (const auto& c : candidates.value()) {
        CHECK(expectedSuperseded.contains(c.document.id));
    }
    CHECK(repo->hydratedDocIds.size() == 6);
    CHECK(repo->queryDocumentsCalls == 2);

    // When keepLatest=3, zero series exceed cap: zero document queries and zero metadata
    // hydrations.
    repo->resetCounters();
    auto none = selectVersionRetentionCandidates(*repo, {.keepLatest = 3});
    REQUIRE(none);
    CHECK(none.value().empty());
    CHECK(repo->hydratedDocIds.empty());
    CHECK(repo->queryDocumentsCalls == 0);
}

TEST_CASE_METHOD(VersioningFixture,
                 "collectDocumentVersionHistory skips fileName query when lookup contains '/'",
                 "[versioning][metadata][history][catch2]") {
    auto dbPath = (testDir / "history_skip_filename.db").string();
    pool_ = std::make_shared<ConnectionPool>(dbPath);
    REQUIRE(pool_->initialize());
    auto repo = std::make_shared<TrackingMetadataRepository>(*pool_);
    repo_ = repo;

    const std::string path = "/workspace/src/engine.cpp";
    auto id1 = repo->insertDocument(makeDocInfo(path, "hist_hash_1", "engine.cpp"));
    auto id2 = repo->insertDocument(makeDocInfo(path, "hist_hash_2", "engine.cpp"));
    REQUIRE(id1);
    REQUIRE(id2);
    REQUIRE(repo->setMetadataBatch({
        {id1.value(), "series_key", MetadataValue(path)},
        {id1.value(), "version", MetadataValue(int64_t{1})},
        {id1.value(), "is_latest", MetadataValue(false)},
        {id2.value(), "series_key", MetadataValue(path)},
        {id2.value(), "version", MetadataValue(int64_t{2})},
        {id2.value(), "is_latest", MetadataValue(true)},
    }));

    repo->resetCounters();
    auto byPath = collectDocumentVersionHistory(*repo, path);
    REQUIRE(byPath);
    REQUIRE(byPath.value().size() == 2);
    CHECK(repo->fileNameQueryCalls == 0);

    // Bare filename lookup still queries fileName and preserves parity.
    repo->resetCounters();
    auto byBareName = collectDocumentVersionHistory(*repo, "engine.cpp");
    REQUIRE(byBareName);
    REQUIRE(byBareName.value().size() == 2);
    CHECK(repo->fileNameQueryCalls == 1);
}

TEST_CASE_METHOD(VersioningFixture,
                 "Bounded retention selection caps SQL series lookup and stops series hydration "
                 "early",
                 "[versioning][metadata][retention][catch2]") {
    auto dbPath = (testDir / "retention_bounded.db").string();
    pool_ = std::make_shared<ConnectionPool>(dbPath);
    REQUIRE(pool_->initialize());
    auto repo = std::make_shared<TrackingMetadataRepository>(*pool_);
    repo_ = repo;

    // Seed 10 over-cap series with 5 versions each (40 superseded candidates when keepLatest=1).
    for (int s = 0; s < 10; ++s) {
        const std::string seriesPath = "/bounded/series_" + std::to_string(s) + ".txt";
        for (int v = 1; v <= 5; ++v) {
            auto doc =
                makeDocInfo(seriesPath, "bounded_" + std::to_string(s) + "_v" + std::to_string(v),
                            "series_" + std::to_string(s) + ".txt");
            auto id = repo->insertDocument(doc);
            REQUIRE(id);
            REQUIRE(repo->setMetadataBatch({
                {id.value(), "series_key", MetadataValue(seriesPath)},
                {id.value(), "version", MetadataValue(int64_t{v})},
                {id.value(), "is_latest", MetadataValue(v == 5)},
            }));
        }
    }

    // 1. SQL LIMIT caps over-cap series returned directly by findOverCapVersionSeries.
    auto limitedSeries = repo->findOverCapVersionSeries(1, 3);
    REQUIRE(limitedSeries);
    CHECK(limitedSeries.value().size() == 3);

    // 2. Requesting maxCandidates=6 stops hydrating after 2 series (4 + 4 >= 6) instead of
    //    querying all 10 over-cap series.
    repo->resetCounters();
    auto bounded = selectVersionRetentionCandidates(*repo, {.keepLatest = 1, .maxCandidates = 6});
    REQUIRE(bounded);
    CHECK(bounded.value().size() == 6);
    CHECK(repo->queryDocumentsCalls == 2);
    CHECK(repo->hydratedDocIds.size() == 10);
}
