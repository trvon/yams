// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <catch2/catch_test_macros.hpp>

#include <yams/metadata/connection_pool.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/path_utils.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <unordered_set>
#include <vector>

using namespace yams::metadata;

namespace {

struct TrigramFixture {
    TrigramFixture() {
        const auto base = std::filesystem::temp_directory_path();
        dbPath =
            base /
            ("grep_trigram_" +
             std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + ".db");
        ConnectionPoolConfig cfg;
        cfg.enableWAL = false;
        cfg.minConnections = 1;
        cfg.maxConnections = 2;
        pool = std::make_unique<ConnectionPool>(dbPath.string(), cfg);
        REQUIRE(pool->initialize().has_value());
        repo = std::make_unique<MetadataRepository>(*pool);
    }
    ~TrigramFixture() {
        repo.reset();
        pool->shutdown();
        std::error_code ec;
        std::filesystem::remove(dbPath, ec);
    }

    int64_t addDocument(const std::string& name, const std::string& hash) {
        DocumentInfo d;
        d.filePath = "/corpus/" + name;
        const auto derived = computePathDerivedValues(d.filePath);
        d.fileName = name;
        d.fileExtension = ".txt";
        d.sha256Hash = hash;
        d.mimeType = "text/plain";
        d.pathPrefix = derived.pathPrefix;
        d.reversePath = derived.reversePath;
        d.pathHash = derived.pathHash;
        d.parentHash = derived.parentHash;
        d.pathDepth = derived.pathDepth;
        const auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
        d.createdTime = d.modifiedTime = d.indexedTime = now;
        auto id = repo->insertDocument(d);
        REQUIRE(id.has_value());
        return id.value();
    }

    std::vector<int64_t> matches(std::vector<std::string> literals) {
        auto result = repo->grepTrigramMatches(literals);
        REQUIRE(result.has_value());
        REQUIRE(result.value().has_value());
        auto ids = *result.value();
        std::ranges::sort(ids);
        return ids;
    }

    std::filesystem::path dbPath;
    std::unique_ptr<ConnectionPool> pool;
    std::unique_ptr<MetadataRepository> repo;
};

} // namespace

TEST_CASE("Grep trigram index narrows documents to those containing a literal",
          "[metadata][grep][trigram]") {
    TrigramFixture f;
    REQUIRE(f.repo->grepTrigramIndexAvailable());
    const auto alpha = f.addDocument("alpha.txt", "hash-alpha");
    const auto beta = f.addDocument("beta.txt", "hash-beta");
    const auto gamma = f.addDocument("gamma.txt", "hash-gamma");
    REQUIRE(f.repo->indexGrepTrigrams(alpha, "hash-alpha", "if (admitDeferrable(work)) run();")
                .has_value());
    REQUIRE(f.repo->indexGrepTrigrams(beta, "hash-beta", "ResourceGovernor admits deferrable work")
                .has_value());
    REQUIRE(f.repo->indexGrepTrigrams(gamma, "hash-gamma", "nothing relevant here").has_value());

    CHECK(f.matches({"admitDeferrable"}) == std::vector<int64_t>{alpha});
    // Case-insensitive, so a case-sensitive grep still sees every possible match.
    CHECK(f.matches({"ADMITDEFERRABLE"}) == std::vector<int64_t>{alpha});
    CHECK(f.matches({"ResourceGovernor"}) == std::vector<int64_t>{beta});
    // Every literal is required.
    CHECK(f.matches({"admit", "work"}) == std::vector<int64_t>{alpha, beta});
    CHECK(f.matches({"admitDeferrable", "Governor"}).empty());
    // Punctuation and spaces are part of trigrams.
    CHECK(f.matches({"run();"}) == std::vector<int64_t>{alpha});
}

TEST_CASE("Grep trigram index cannot narrow on literals shorter than three characters",
          "[metadata][grep][trigram]") {
    TrigramFixture f;
    const auto doc = f.addDocument("short.txt", "hash-short");
    REQUIRE(f.repo->indexGrepTrigrams(doc, "hash-short", "ab cd").has_value());
    const std::vector<std::string> shortOnly{"ab", "c"};
    auto result = f.repo->grepTrigramMatches(shortOnly);
    REQUIRE(result.has_value());
    CHECK_FALSE(result.value().has_value());
    // A usable literal still narrows when a short one sits beside it.
    CHECK(f.matches({"ab", "b c"}) == std::vector<int64_t>{doc});
    CHECK(f.matches({"ab", "xyz"}).empty());
}

TEST_CASE("Grep trigram index splits literals into characters, not bytes",
          "[metadata][grep][trigram][utf8]") {
    TrigramFixture f;
    const auto doc = f.addDocument("utf8.txt", "hash-utf8");
    REQUIRE(f.repo->indexGrepTrigrams(doc, "hash-utf8", "un café crème brûlée").has_value());
    // "afé" is three characters but four bytes; byte trigrams would not match the index.
    CHECK(f.matches({"afé"}) == std::vector<int64_t>{doc});
    CHECK(f.matches({"crème"}) == std::vector<int64_t>{doc});
    CHECK(f.matches({"crèmes"}).empty());
}

TEST_CASE("Grep trigram coverage tracks indexed content and removal",
          "[metadata][grep][trigram][coverage]") {
    TrigramFixture f;
    const auto doc = f.addDocument("doc.txt", "hash-v1");
    REQUIRE(f.repo->indexGrepTrigrams(doc, "hash-v1", "first version text").has_value());
    {
        auto coverage = f.repo->grepTrigramCoverage();
        REQUIRE(coverage.has_value());
        REQUIRE(coverage.value().contains(doc));
        CHECK(coverage.value().at(doc) == "hash-v1");
    }
    // Re-indexing replaces the trigrams and the covered hash.
    REQUIRE(f.repo->indexGrepTrigrams(doc, "hash-v2", "second revision words").has_value());
    CHECK(f.matches({"first version"}).empty());
    CHECK(f.matches({"second revision"}) == std::vector<int64_t>{doc});
    CHECK(f.repo->grepTrigramCoverage().value().at(doc) == "hash-v2");

    REQUIRE(f.repo->removeGrepTrigrams(doc).has_value());
    CHECK(f.matches({"second revision"}).empty());
    CHECK_FALSE(f.repo->grepTrigramCoverage().value().contains(doc));
}

TEST_CASE("Grep trigram index tolerates bytes that are not valid UTF-8",
          "[metadata][grep][trigram][utf8]") {
    TrigramFixture f;
    const auto doc = f.addDocument("bin.txt", "hash-bin");
    std::string bytes = "needle_one ";
    bytes += static_cast<char>(0xFF);
    bytes += static_cast<char>(0xC3);
    bytes += " needle_two";
    REQUIRE(f.repo->indexGrepTrigrams(doc, "hash-bin", bytes).has_value());
    CHECK(f.matches({"needle_one"}) == std::vector<int64_t>{doc});
    CHECK(f.matches({"needle_two"}) == std::vector<int64_t>{doc});
}

TEST_CASE("Grep trigram index reads past NUL bytes", "[metadata][grep][trigram][utf8]") {
    // Executables and archives carry NUL bytes long before the text grep finds in them. The
    // bundled SQLite trigram tokenizer stops at a NUL code point, so a document indexed with one
    // would be marked covered while most of its trigrams were never stored.
    TrigramFixture f;
    const auto doc = f.addDocument("a.out", "hash-nul");
    std::string bytes = "header";
    bytes.push_back('\0');
    bytes += "TODO later";
    bytes.push_back('\0');
    bytes.push_back('\0');
    bytes += "admitDeferrable";
    REQUIRE(f.repo->indexGrepTrigrams(doc, "hash-nul", bytes).has_value());
    CHECK(f.matches({"TODO"}) == std::vector<int64_t>{doc});
    CHECK(f.matches({"admitDeferrable"}) == std::vector<int64_t>{doc});

    std::string withNul = "der";
    withNul.push_back('\0');
    withNul += "TOD";
    CHECK(f.matches({withNul}) == std::vector<int64_t>{doc});
}

TEST_CASE("grepTrigramUncoveredIds returns uncovered and stale docs while respecting mime, "
          "expiry, and limit",
          "[metadata][grep][trigram][uncovered]") {
    TrigramFixture f;
    REQUIRE(f.repo->grepTrigramIndexAvailable());

    const auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
    auto addCustomDoc = [&](const std::string& name, const std::string& hash,
                            const std::string& mime, int64_t fileSize,
                            std::optional<std::chrono::sys_seconds> expiresAt = std::nullopt) {
        DocumentInfo d;
        d.filePath = "/corpus/" + name;
        const auto derived = computePathDerivedValues(d.filePath);
        d.fileName = name;
        d.fileExtension = ".txt";
        d.sha256Hash = hash;
        d.mimeType = mime;
        d.fileSize = fileSize;
        d.pathPrefix = derived.pathPrefix;
        d.reversePath = derived.reversePath;
        d.pathHash = derived.pathHash;
        d.parentHash = derived.parentHash;
        d.pathDepth = derived.pathDepth;
        d.createdTime = d.modifiedTime = d.indexedTime = now;
        d.expiresAt = expiresAt;
        auto id = f.repo->insertDocument(d);
        REQUIRE(id.has_value());
        return id.value();
    };

    const auto covered = addCustomDoc("covered.txt", "hash-covered", "text/plain", 128);
    const auto uncovered = addCustomDoc("uncovered.txt", "hash-uncovered", "text/plain", 128);
    const auto stale = addCustomDoc("stale.txt", "hash-stale-v2", "text/plain", 128);
    // Large text file that grepTrigramPending(limit, maxBytes) would skip must still appear here.
    const auto largeText =
        addCustomDoc("large.txt", "hash-large", "text/plain", 50LL * 1024LL * 1024LL);
    (void)addCustomDoc("photo.png", "hash-png", "image/png", 1024);
    (void)addCustomDoc("archive.zip", "hash-zip", "application/zip", 1024);
    (void)addCustomDoc("expired.txt", "hash-expired", "text/plain", 128,
                       now - std::chrono::seconds(60));

    REQUIRE(f.repo->indexGrepTrigrams(covered, "hash-covered", "covered content").has_value());
    REQUIRE(f.repo->indexGrepTrigrams(stale, "hash-stale-v1", "old stale content").has_value());

    auto allUncovered = f.repo->grepTrigramUncoveredIds(100);
    REQUIRE(allUncovered.has_value());
    auto ids = allUncovered.value();
    std::ranges::sort(ids);
    std::vector<int64_t> expected{uncovered, stale, largeText};
    std::ranges::sort(expected);
    CHECK(ids == expected);

    auto limited = f.repo->grepTrigramUncoveredIds(2);
    REQUIRE(limited.has_value());
    CHECK(limited.value().size() == 2);
    for (int64_t id : limited.value()) {
        CHECK(std::ranges::find(expected, id) != expected.end());
    }

    auto zero = f.repo->grepTrigramUncoveredIds(0);
    REQUIRE(zero.has_value());
    CHECK(zero.value().empty());
}

TEST_CASE("queryDocumentsForGrepCandidates filters by documentIds including chunking over 500 IDs",
          "[metadata][grep][documentIds]") {
    TrigramFixture f;
    const auto baseTime =
        std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now()) -
        std::chrono::seconds(1000);

    std::vector<int64_t> allTextIds;
    allTextIds.reserve(620);
    for (int i = 0; i < 620; ++i) {
        DocumentInfo d;
        d.filePath = "/corpus/file_" + std::to_string(i) + ".txt";
        const auto derived = computePathDerivedValues(d.filePath);
        d.fileName = "file_" + std::to_string(i) + ".txt";
        d.fileExtension = ".txt";
        d.sha256Hash = "hash-" + std::to_string(i);
        d.mimeType = (i % 20 == 0) ? "image/png" : "text/plain";
        d.fileSize = 64;
        d.pathPrefix = derived.pathPrefix;
        d.reversePath = derived.reversePath;
        d.pathHash = derived.pathHash;
        d.parentHash = derived.parentHash;
        d.pathDepth = derived.pathDepth;
        d.createdTime = d.modifiedTime = d.indexedTime = baseTime + std::chrono::seconds(i);
        auto id = f.repo->insertDocument(d);
        REQUIRE(id.has_value());
        if (i % 20 != 0) {
            allTextIds.push_back(id.value());
        }
    }

    DocumentQueryOptions unfilteredOpts;
    unfilteredOpts.usePathLocations = true;
    unfilteredOpts.currentPathsOnly = true;
    unfilteredOpts.excludeBinaryMimeTypes = true;
    auto unfilteredRes = f.repo->queryDocumentsForGrepCandidates(unfilteredOpts);
    REQUIRE(unfilteredRes.has_value());

    // Build a >500 ID subset with duplicates and a non-existent ID to verify chunking + dedup.
    std::vector<int64_t> subset;
    subset.reserve(560);
    for (std::size_t i = 0; i < allTextIds.size() && subset.size() < 550; ++i) {
        subset.push_back(allTextIds[i]);
    }
    subset.push_back(allTextIds[0]);
    subset.push_back(allTextIds[1]);
    subset.push_back(9999999);

    std::unordered_set<int64_t> subsetSet(subset.begin(), subset.end());
    std::vector<int64_t> expectedIds;
    std::vector<std::string> expectedPaths;
    for (const auto& cand : unfilteredRes.value()) {
        if (subsetSet.contains(cand.id)) {
            expectedIds.push_back(cand.id);
            expectedPaths.push_back(cand.filePath);
        }
    }
    REQUIRE(expectedIds.size() == 550);

    DocumentQueryOptions filteredOpts = unfilteredOpts;
    filteredOpts.documentIds = subset;
    auto filteredRes = f.repo->queryDocumentsForGrepCandidates(filteredOpts);
    REQUIRE(filteredRes.has_value());

    std::vector<int64_t> actualIds;
    std::vector<std::string> actualPaths;
    actualIds.reserve(filteredRes.value().size());
    actualPaths.reserve(filteredRes.value().size());
    for (const auto& cand : filteredRes.value()) {
        actualIds.push_back(cand.id);
        actualPaths.push_back(cand.filePath);
    }
    CHECK(actualIds == expectedIds);
    CHECK(actualPaths == expectedPaths);

    // Verify limit + offset on chunked path.
    DocumentQueryOptions pagedOpts = filteredOpts;
    pagedOpts.offset = 10;
    pagedOpts.limit = 25;
    auto pagedRes = f.repo->queryDocumentsForGrepCandidates(pagedOpts);
    REQUIRE(pagedRes.has_value());
    REQUIRE(pagedRes.value().size() == 25);
    for (std::size_t i = 0; i < 25; ++i) {
        CHECK(pagedRes.value()[i].id == expectedIds[10 + i]);
    }

    // Verify small single-query path.
    DocumentQueryOptions smallOpts = unfilteredOpts;
    smallOpts.documentIds = {allTextIds[5], allTextIds[15], allTextIds[25]};
    auto smallRes = f.repo->queryDocumentsForGrepCandidates(smallOpts);
    REQUIRE(smallRes.has_value());
    REQUIRE(smallRes.value().size() == 3);
    CHECK(smallRes.value()[0].id == allTextIds[25]);
    CHECK(smallRes.value()[1].id == allTextIds[15]);
    CHECK(smallRes.value()[2].id == allTextIds[5]);
}

TEST_CASE(
    "grepTrigramHasCoverage and unfiltered grep candidate cache stay consistent across writes",
    "[metadata][grep][trigram][cache]") {
    TrigramFixture f;
    REQUIRE(f.repo->grepTrigramIndexAvailable());
    CHECK_FALSE(f.repo->grepTrigramHasCoverage());

    const auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
    auto insertTextDoc = [&](const std::string& path, const std::string& hash) -> int64_t {
        DocumentInfo d;
        d.filePath = path;
        const auto derived = computePathDerivedValues(d.filePath);
        d.fileName = std::filesystem::path(path).filename().string();
        d.fileExtension = ".cpp";
        d.sha256Hash = hash;
        d.mimeType = "text/plain";
        d.fileSize = 64;
        d.pathPrefix = derived.pathPrefix;
        d.reversePath = derived.reversePath;
        d.pathHash = derived.pathHash;
        d.parentHash = derived.parentHash;
        d.pathDepth = derived.pathDepth;
        d.createdTime = d.modifiedTime = d.indexedTime = now;
        auto id = f.repo->insertDocument(d);
        REQUIRE(id.has_value());
        return id.value();
    };

    const auto doc1 = insertTextDoc("/repo/a.cpp", "hash_a");
    const auto doc2 = insertTextDoc("/repo/b.cpp", "hash_b");

    DocumentQueryOptions unfiltered;
    unfiltered.usePathLocations = true;
    unfiltered.currentPathsOnly = true;
    unfiltered.excludeBinaryMimeTypes = true;
    unfiltered.likePattern = "%";

    auto first = f.repo->queryDocumentsForGrepCandidates(unfiltered);
    REQUIRE(first.has_value());
    REQUIRE(first.value().size() == 2);

    // Second read hits cache and returns identical snapshot.
    auto second = f.repo->queryDocumentsForGrepCandidates(unfiltered);
    REQUIRE(second.has_value());
    REQUIRE(second.value().size() == 2);
    CHECK(second.value()[0].id == first.value()[0].id);
    CHECK(second.value()[1].id == first.value()[1].id);

    // Inserting a new document immediately invalidates the candidate cache.
    const auto doc3 = insertTextDoc("/repo/c.cpp", "hash_c");
    auto afterInsert = f.repo->queryDocumentsForGrepCandidates(unfiltered);
    REQUIRE(afterInsert.has_value());
    CHECK(afterInsert.value().size() == 3);

    // Deleting a document immediately invalidates the candidate cache.
    REQUIRE(f.repo->deleteDocument(doc3).has_value());
    auto afterDelete = f.repo->queryDocumentsForGrepCandidates(unfiltered);
    REQUIRE(afterDelete.has_value());
    CHECK(afterDelete.value().size() == 2);

    // Trigram coverage flips false -> true -> false on index/remove.
    REQUIRE(f.repo->indexGrepTrigrams(doc1, "hash_a", "ResourceGovernor").has_value());
    CHECK(f.repo->grepTrigramHasCoverage());
    auto uncovered1 = f.repo->grepTrigramUncoveredIds(100);
    REQUIRE(uncovered1.has_value());
    CHECK(uncovered1.value() == std::vector<int64_t>{doc2});

    REQUIRE(f.repo->removeGrepTrigrams(doc1).has_value());
    CHECK_FALSE(f.repo->grepTrigramHasCoverage());
    auto uncovered2 = f.repo->grepTrigramUncoveredIds(100);
    REQUIRE(uncovered2.has_value());
    CHECK(uncovered2.value().size() == 2);
}

TEST_CASE("Path CTE fast path stays exact across path-head, legacy, and historical writes",
          "[metadata][grep][list][path_cte][catch2]") {
    TrigramFixture f;
    const auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());

    auto makeDoc = [&](std::string path, std::string hash, std::chrono::sys_seconds ts) {
        DocumentInfo d;
        d.filePath = std::move(path);
        d.fileName = std::filesystem::path(d.filePath).filename().string();
        d.fileExtension = ".cpp";
        d.fileSize = 64;
        d.sha256Hash = std::move(hash);
        d.mimeType = "text/plain";
        d.contentExtracted = true;
        auto derived = computePathDerivedValues(d.filePath);
        d.pathPrefix = derived.pathPrefix;
        d.reversePath = derived.reversePath;
        d.pathHash = derived.pathHash;
        d.parentHash = derived.parentHash;
        d.pathDepth = derived.pathDepth;
        d.createdTime = d.modifiedTime = d.indexedTime = ts;
        return d;
    };

    // 1. Insert brand-new unique paths with inline path-head recording (fast path active).
    std::vector<BatchDocumentInsert> batch;
    for (int i = 0; i < 3; ++i) {
        BatchDocumentInsert item;
        item.info = makeDoc("/repo/fast_" + std::to_string(i) + ".cpp",
                            "fast_hash_" + std::to_string(i), now + std::chrono::seconds(i));
        item.recordPathHeadInTransaction = true;
        item.initializePathSeriesInTransaction = true;
        batch.push_back(std::move(item));
    }
    auto batchRes = f.repo->batchInsertDocumentsWithMetadata(batch);
    REQUIRE(batchRes.has_value());
    REQUIRE(batchRes.value().size() == 3);

    DocumentQueryOptions allOpts;
    allOpts.usePathLocations = true;
    allOpts.currentPathsOnly = false;
    allOpts.orderByIndexedDesc = true;
    allOpts.limit = 10;

    DocumentQueryOptions curOpts = allOpts;
    curOpts.currentPathsOnly = true;

    CHECK(f.repo->countDocuments(allOpts).value() == 3);
    CHECK(f.repo->countDocuments(curOpts).value() == 3);
    CHECK(f.repo->queryDocumentsForListProjection(allOpts).value().size() == 3);
    CHECK(f.repo->queryDocumentsForGrepCandidates(curOpts).value().size() == 3);

    // 2. Insert a legacy pathless document: legacy branch latch must surface it immediately.
    auto legacyId = f.repo->insertDocument(
        makeDoc("/repo/legacy.cpp", "legacy_hash", now + std::chrono::seconds(10)));
    REQUIRE(legacyId.has_value());
    CHECK(f.repo->countDocuments(allOpts).value() == 4);
    CHECK(f.repo->countDocuments(curOpts).value() == 4);
    CHECK(f.repo->queryDocumentsForListProjection(allOpts).value().size() == 4);

    // 3. Overwrite an existing path with a newer version: currentPathsOnly=true returns 4 while
    //    currentPathsOnly=false returns 5 (including historical row).
    auto v2Doc = makeDoc("/repo/fast_0.cpp", "fast_hash_0_v2", now + std::chrono::seconds(20));
    auto v2Id = f.repo->insertDocument(v2Doc);
    REQUIRE(v2Id.has_value());
    REQUIRE(f.repo->recordDocumentPath(v2Doc, v2Id.value(), {}).has_value());

    CHECK(f.repo->countDocuments(curOpts).value() == 4);
    CHECK(f.repo->countDocuments(allOpts).value() == 5);
    CHECK(f.repo->queryDocumentsForListProjection(curOpts).value().size() == 4);
    CHECK(f.repo->queryDocumentsForListProjection(allOpts).value().size() == 5);
}

TEST_CASE("hydrateListDocumentsBatch fuses path metadata, legacy fallback, tagsOnly, and previews",
          "[metadata][list][hydrate][catch2]") {
    TrigramFixture f;
    const auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());

    auto makeDoc = [&](std::string path, std::string hash, std::chrono::sys_seconds ts) {
        DocumentInfo d;
        d.filePath = std::move(path);
        d.fileName = std::filesystem::path(d.filePath).filename().string();
        d.fileExtension = ".txt";
        d.fileSize = 64;
        d.sha256Hash = std::move(hash);
        d.mimeType = "text/plain";
        d.contentExtracted = true;
        auto derived = computePathDerivedValues(d.filePath);
        d.pathPrefix = derived.pathPrefix;
        d.reversePath = derived.reversePath;
        d.pathHash = derived.pathHash;
        d.parentHash = derived.parentHash;
        d.pathDepth = derived.pathDepth;
        d.createdTime = d.modifiedTime = d.indexedTime = ts;
        return d;
    };

    // 1. Modern path-head document WITH a tag + non-tag metadata.
    std::vector<BatchDocumentInsert> batch;
    {
        BatchDocumentInsert item;
        item.info = makeDoc("/list/tagged.txt", "hash_tagged", now);
        item.tags = {{"tag:alpha", MetadataValue("alpha")}, {"owner", MetadataValue("alice")}};
        item.recordPathHeadInTransaction = true;
        item.initializePathSeriesInTransaction = true;
        batch.push_back(std::move(item));
    }
    // 2. Modern path-head document WITHOUT any tags.
    {
        BatchDocumentInsert item;
        item.info = makeDoc("/list/plain.txt", "hash_plain", now + std::chrono::seconds(1));
        item.tags = {{"owner", MetadataValue("bob")}};
        item.recordPathHeadInTransaction = true;
        item.initializePathSeriesInTransaction = true;
        batch.push_back(std::move(item));
    }
    auto batchRes = f.repo->batchInsertDocumentsWithMetadata(batch);
    REQUIRE(batchRes.has_value());
    REQUIRE(batchRes.value().size() == 2);
    const int64_t taggedId = batchRes.value()[0].documentId;
    const int64_t plainId = batchRes.value()[1].documentId;

    DocumentContent c1;
    c1.documentId = taggedId;
    c1.contentText = "tagged content preview body";
    c1.contentLength = static_cast<int64_t>(c1.contentText.size());
    REQUIRE(f.repo->insertContent(c1).has_value());

    // A) Modern-only tagsOnly + snippets: plain.txt skips JSON parse cleanly, tagged.txt keeps tag.
    std::vector<std::pair<std::string, int64_t>> modernLocs = {
        {"/list/tagged.txt", taggedId},
        {"/list/plain.txt", plainId},
    };
    MetadataRepository::ListHydrationOptions tagsOnlyOpts;
    tagsOnlyOpts.includeMetadata = true;
    tagsOnlyOpts.tagsOnly = true;
    tagsOnlyOpts.includeSnippets = true;
    tagsOnlyOpts.previewMaxChars = 256;

    auto resTagsOnly = f.repo->hydrateListDocumentsBatch(modernLocs, tagsOnlyOpts);
    REQUIRE(resTagsOnly.has_value());
    REQUIRE(resTagsOnly.value().pathMetadata.size() == 2);
    REQUIRE(resTagsOnly.value().pathMetadata[0].has_value());
    CHECK(resTagsOnly.value().pathMetadata[0]->contains("tag:alpha"));
    CHECK_FALSE(resTagsOnly.value().pathMetadata[0]->contains("owner"));
    REQUIRE(resTagsOnly.value().pathMetadata[1].has_value());
    CHECK(resTagsOnly.value().pathMetadata[1]->empty());
    // All locations resolved via document_path_heads, so fallback metadata map stays empty.
    CHECK(resTagsOnly.value().fallbackMetadata.empty());
    CHECK(resTagsOnly.value().contentPreviews.at(taggedId) == "tagged content preview body");

    // B) Full metadata (tagsOnly=false) returns both tag and non-tag keys.
    MetadataRepository::ListHydrationOptions fullOpts;
    fullOpts.includeMetadata = true;
    fullOpts.tagsOnly = false;
    auto resFull = f.repo->hydrateListDocumentsBatch(modernLocs, fullOpts);
    REQUIRE(resFull.has_value());
    REQUIRE(resFull.value().pathMetadata[0].has_value());
    CHECK(resFull.value().pathMetadata[0]->at("owner").asString() == "alice");
    REQUIRE(resFull.value().pathMetadata[1].has_value());
    CHECK(resFull.value().pathMetadata[1]->at("owner").asString() == "bob");

    // C) Legacy pathless document falls back to metadata table cleanly.
    auto legacyIdRes = f.repo->insertDocument(
        makeDoc("/list/legacy.txt", "hash_legacy", now + std::chrono::seconds(2)));
    REQUIRE(legacyIdRes.has_value());
    const int64_t legacyId = legacyIdRes.value();
    REQUIRE(f.repo->setMetadata(legacyId, "tag:legacy", MetadataValue("legacy")).has_value());

    auto mixedLocs = modernLocs;
    mixedLocs.emplace_back("/list/legacy.txt", legacyId);
    auto resMixed = f.repo->hydrateListDocumentsBatch(mixedLocs, fullOpts);
    REQUIRE(resMixed.has_value());
    REQUIRE(resMixed.value().pathMetadata.size() == 3);
    CHECK(resMixed.value().pathMetadata[0].has_value());
    CHECK(resMixed.value().pathMetadata[1].has_value());
    CHECK_FALSE(resMixed.value().pathMetadata[2].has_value());
    REQUIRE(resMixed.value().fallbackMetadata.contains(legacyId));
    CHECK(resMixed.value().fallbackMetadata.at(legacyId).at("tag:legacy").asString() == "legacy");
}

TEST_CASE("hasActivePathProtection and isPathImmutable latch across metadata write paths",
          "[metadata][protection][catch2]") {
    TrigramFixture f;
    const auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());

    auto makeDoc = [&](std::string path, std::string hash) {
        DocumentInfo d;
        d.filePath = std::move(path);
        d.fileName = std::filesystem::path(d.filePath).filename().string();
        d.fileExtension = ".txt";
        d.fileSize = 32;
        d.sha256Hash = std::move(hash);
        d.mimeType = "text/plain";
        auto derived = computePathDerivedValues(d.filePath);
        d.pathPrefix = derived.pathPrefix;
        d.reversePath = derived.reversePath;
        d.pathHash = derived.pathHash;
        d.parentHash = derived.parentHash;
        d.pathDepth = derived.pathDepth;
        d.createdTime = d.modifiedTime = d.indexedTime = now;
        return d;
    };

    // Fresh DB: fast-path returns false.
    CHECK_FALSE(f.repo->hasActivePathProtection("/prot/a.txt").value());
    CHECK_FALSE(f.repo->isPathImmutable("/prot/a.txt").value());

    // Insert a normal document with no protection keys: still false.
    BatchDocumentInsert normalItem;
    normalItem.info = makeDoc("/prot/normal.txt", "hash_norm");
    normalItem.tags = {{"owner", MetadataValue("dev")}};
    normalItem.recordPathHeadInTransaction = true;
    normalItem.initializePathSeriesInTransaction = true;
    std::vector<BatchDocumentInsert> normalBatch{std::move(normalItem)};
    auto normRes = f.repo->batchInsertDocumentsWithMetadata(normalBatch);
    REQUIRE(normRes.has_value());
    const int64_t normId = normRes.value()[0].documentId;
    CHECK_FALSE(f.repo->hasActivePathProtection("/prot/normal.txt").value());

    // Apply locked_keys via applyDocumentPathMetadata: latch must flip to true immediately.
    REQUIRE(f.repo
                ->applyDocumentPathMetadata(normId, {{std::string(kLockedKeysMetadataKey),
                                                      std::optional<std::string>("owner")}})
                .has_value());
    CHECK(f.repo->hasActivePathProtection("/prot/normal.txt").value());
    CHECK_FALSE(f.repo->isPathImmutable("/prot/normal.txt").value());

    // Insert an immutable path via batchInsertDocumentsWithMetadata on a fresh DB to verify batch
    // insert latch independently.
    TrigramFixture f2;
    CHECK_FALSE(f2.repo->hasActivePathProtection("/prot/imm.txt").value());
    BatchDocumentInsert immItem;
    immItem.info = makeDoc("/prot/imm.txt", "hash_imm");
    immItem.tags = {{std::string(kImmutableMetadataKey), MetadataValue("1")}};
    immItem.recordPathHeadInTransaction = true;
    immItem.initializePathSeriesInTransaction = true;
    std::vector<BatchDocumentInsert> immBatch{std::move(immItem)};
    REQUIRE(f2.repo->batchInsertDocumentsWithMetadata(immBatch).has_value());
    CHECK(f2.repo->hasActivePathProtection("/prot/imm.txt").value());
    CHECK(f2.repo->isPathImmutable("/prot/imm.txt").value());

    // Fresh MetadataRepository instance reopened on f2's DB must detect existing protection on
    // startup probe.
    MetadataRepository reopened(*f2.pool);
    CHECK(reopened.hasActivePathProtection("/prot/imm.txt").value());
    CHECK(reopened.isPathImmutable("/prot/imm.txt").value());
}

TEST_CASE("CAS overwrite and deleteDocument preserve historical and legacy path visibility",
          "[metadata][cas][path_cte][catch2]") {
    TrigramFixture f;
    const auto now = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());

    auto makeDoc = [&](std::string path, std::string hash, std::chrono::sys_seconds ts) {
        DocumentInfo d;
        d.filePath = std::move(path);
        d.fileName = std::filesystem::path(d.filePath).filename().string();
        d.fileExtension = ".txt";
        d.fileSize = 32;
        d.sha256Hash = std::move(hash);
        d.mimeType = "text/plain";
        auto derived = computePathDerivedValues(d.filePath);
        d.pathPrefix = derived.pathPrefix;
        d.reversePath = derived.reversePath;
        d.pathHash = derived.pathHash;
        d.parentHash = derived.parentHash;
        d.pathDepth = derived.pathDepth;
        d.createdTime = d.modifiedTime = d.indexedTime = ts;
        return d;
    };

    auto v1 = f.repo->insertDocumentWithMetadataCas(makeDoc("/board/active.txt", "hash_v1", now),
                                                    {}, "none", nullptr, false,
                                                    /*initializePathSeriesInTransaction=*/true);
    REQUIRE(v1.has_value());

    auto v2 = f.repo->insertDocumentWithMetadataCas(
        makeDoc("/board/active.txt", "hash_v2", now + std::chrono::seconds(1)), {}, "hash_v1",
        nullptr, false, /*initializePathSeriesInTransaction=*/true);
    REQUIRE(v2.has_value());

    DocumentQueryOptions allOpts;
    allOpts.usePathLocations = true;
    allOpts.currentPathsOnly = false;
    allOpts.limit = 10;

    DocumentQueryOptions curOpts = allOpts;
    curOpts.currentPathsOnly = true;

    CHECK(f.repo->countDocuments(curOpts).value() == 1);
    CHECK(f.repo->countDocuments(allOpts).value() == 2);
    CHECK(f.repo->queryDocumentsForListProjection(allOpts).value().size() == 2);

    // Deleting v2 cascades document_path_heads; v1 must remain visible via legacy branch latch.
    REQUIRE(f.repo->deleteDocument(v2.value()).has_value());
    CHECK(f.repo->countDocuments(curOpts).value() == 1);
    CHECK(f.repo->queryDocumentsForListProjection(curOpts).value().size() == 1);
}
