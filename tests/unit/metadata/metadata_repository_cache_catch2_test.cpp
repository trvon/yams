// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2025 YAMS Contributors

// Smoke test for path cache snapshot behavior via findDocumentByExactPath

#include <atomic>
#include <chrono>
#include <filesystem>
#include <thread>
#include <vector>

#include <catch2/catch_test_macros.hpp>

#include <yams/metadata/connection_pool.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/path_utils.h>
#include <yams/storage/corpus_stats.h>

using namespace std::chrono;
using namespace yams::metadata;

namespace {

std::filesystem::path tempDbPath(const char* prefix) {
    const char* t = std::getenv("YAMS_TEST_TMPDIR");
    auto base = (t && *t) ? std::filesystem::path(t) : std::filesystem::temp_directory_path();
    std::error_code ec;
    std::filesystem::create_directories(base, ec);
    auto ts = std::chrono::steady_clock::now().time_since_epoch().count();
    auto p = base / (std::string(prefix) + std::to_string(ts) + ".db");
    std::filesystem::remove(p, ec);
    return p;
}

DocumentInfo mk(const std::string& path, const std::string& hash) {
    DocumentInfo d;
    d.filePath = path;
    auto derived = computePathDerivedValues(path);
    d.fileName = std::filesystem::path(derived.normalizedPath).filename().string();
    d.fileExtension = std::filesystem::path(d.fileName).extension().string();
    d.sha256Hash = hash;
    d.pathPrefix = derived.pathPrefix;
    d.reversePath = derived.reversePath;
    d.pathHash = derived.pathHash;
    d.parentHash = derived.parentHash;
    d.pathDepth = derived.pathDepth;
    auto now = floor<seconds>(system_clock::now());
    d.createdTime = d.modifiedTime = d.indexedTime = now;
    return d;
}

} // namespace

TEST_CASE("MetadataRepositoryCache: repeated exact path hits cache", "[unit][metadata][cache]") {
    auto dbPath = tempDbPath("repo_cache_catch2_");
    ConnectionPool pool(dbPath.string());
    REQUIRE(pool.initialize().has_value());
    MetadataRepository repo(pool);

    auto id = repo.insertDocument(mk("/cache/hit.md", "H1"));
    REQUIRE(id.has_value());

    // First call should populate cache
    auto first = repo.findDocumentByExactPath("/cache/hit.md");
    REQUIRE(first.has_value());
    REQUIRE(first.value().has_value());
    auto d1 = first.value().value();
    CHECK((d1.filePath == "/cache/hit.md"));

    // Second call should return same doc (served from cache path in repo)
    auto second = repo.findDocumentByExactPath("/cache/hit.md");
    REQUIRE(second.has_value());
    REQUIRE(second.value().has_value());
    auto d2 = second.value().value();
    CHECK((d2.filePath == d1.filePath));
    CHECK((d2.sha256Hash == d1.sha256Hash));

    // Cleanup
    pool.shutdown();
    std::error_code ec;
    std::filesystem::remove(dbPath, ec);
}

TEST_CASE("MetadataRepositoryCache: mutations invalidate cached path entries",
          "[unit][metadata][cache]") {
    auto dbPath = tempDbPath("repo_cache_invalidate_catch2_");
    ConnectionPool pool(dbPath.string());
    REQUIRE(pool.initialize().has_value());
    MetadataRepository repo(pool);

    constexpr int kDocs = 40; // > flush threshold (32) so entries land in the snapshot
    std::vector<int64_t> ids;
    for (int i = 0; i < kDocs; ++i) {
        auto path = "/cache/inv_" + std::to_string(i) + ".md";
        auto id = repo.insertDocument(mk(path, "H" + std::to_string(i)));
        REQUIRE(id.has_value());
        ids.push_back(id.value());
    }
    for (int i = 0; i < kDocs; ++i) {
        auto path = "/cache/inv_" + std::to_string(i) + ".md";
        auto found = repo.findDocumentByExactPath(path);
        REQUIRE(found.has_value());
        REQUIRE(found.value().has_value());
    }

    SECTION("deleteDocument removes the cached entry") {
        REQUIRE(repo.deleteDocument(ids[5]).has_value());
        auto after = repo.findDocumentByExactPath("/cache/inv_5.md");
        REQUIRE(after.has_value());
        CHECK_FALSE(after.value().has_value());
    }

    SECTION("updateDocument refreshes the cached entry") {
        auto current = repo.findDocumentByExactPath("/cache/inv_6.md");
        REQUIRE(current.has_value());
        REQUIRE(current.value().has_value());
        auto doc = current.value().value();
        doc.sha256Hash = "H6_updated";
        REQUIRE(repo.updateDocument(doc).has_value());

        auto after = repo.findDocumentByExactPath("/cache/inv_6.md");
        REQUIRE(after.has_value());
        REQUIRE(after.value().has_value());
        CHECK((after.value()->sha256Hash == "H6_updated"));
    }

    SECTION("rename invalidates the old path") {
        auto current = repo.findDocumentByExactPath("/cache/inv_7.md");
        REQUIRE(current.has_value());
        REQUIRE(current.value().has_value());
        auto doc = current.value().value();
        auto derived = computePathDerivedValues("/cache/renamed_7.md");
        doc.filePath = "/cache/renamed_7.md";
        doc.fileName = "renamed_7.md";
        doc.pathPrefix = derived.pathPrefix;
        doc.reversePath = derived.reversePath;
        doc.pathHash = derived.pathHash;
        doc.parentHash = derived.parentHash;
        doc.pathDepth = derived.pathDepth;
        REQUIRE(repo.updateDocument(doc).has_value());

        auto oldPath = repo.findDocumentByExactPath("/cache/inv_7.md");
        REQUIRE(oldPath.has_value());
        CHECK_FALSE(oldPath.value().has_value());

        auto newPath = repo.findDocumentByExactPath("/cache/renamed_7.md");
        REQUIRE(newPath.has_value());
        CHECK(newPath.value().has_value());
    }

    SECTION("deleteDocumentsBatch removes cached entries") {
        REQUIRE(repo.deleteDocumentsBatch({ids[8], ids[9]}).has_value());
        auto a = repo.findDocumentByExactPath("/cache/inv_8.md");
        REQUIRE(a.has_value());
        CHECK_FALSE(a.value().has_value());
        auto b = repo.findDocumentByExactPath("/cache/inv_9.md");
        REQUIRE(b.has_value());
        CHECK_FALSE(b.value().has_value());
    }

    pool.shutdown();
    std::error_code ec;
    std::filesystem::remove(dbPath, ec);
}

TEST_CASE("MetadataRepository: fresh instance over existing DB hydrates counters on first write",
          "[unit][metadata][counters]") {
    auto dbPath = tempDbPath("repo_counter_hydrate_catch2_");
    ConnectionPool pool(dbPath.string());
    REQUIRE(pool.initialize().has_value());

    std::vector<int64_t> ids;
    {
        MetadataRepository primary(pool);
        primary.initializeCounters();
        for (int i = 0; i < 3; ++i) {
            auto id = primary.insertDocument(
                mk("/counters/doc_" + std::to_string(i) + ".md", "CH" + std::to_string(i)));
            REQUIRE(id.has_value());
            ids.push_back(id.value());
        }
        REQUIRE(primary.setMetadata(ids[0], "tag:primary", MetadataValue(std::string("true")))
                    .has_value());
    }

    // Second instance over the same DB, attached without initializeCounters()
    // — the stateless-CLI case. Tagging a previously untagged document bumps
    // docsWithTags by +1; the counters must be hydrated from the DB first or
    // the kv_ops invariant (docsWithTags <= docCount) fires against a
    // still-zero document count (previous behavior: SIGABRT).
    MetadataRepository fresh(pool);
    auto setRes = fresh.setMetadata(ids[1], "tag:fresh", MetadataValue(std::string("true")));
    REQUIRE(setRes.has_value());

    auto count = fresh.getDocumentCount();
    REQUIRE(count.has_value());
    CHECK(count.value() == 3);

    auto stats = fresh.getCorpusStats();
    REQUIRE(stats.has_value());
    CHECK(stats.value().docCount == 3);
    CHECK(stats.value().docsWithTags >= 1);
    CHECK(stats.value().docsWithTags <= stats.value().docCount);

    pool.shutdown();
    std::error_code ec;
    std::filesystem::remove(dbPath, ec);
}

TEST_CASE("MetadataRepositoryCache: concurrent exact path lookups stay coherent",
          "[unit][metadata][cache][concurrency]") {
    auto dbPath = tempDbPath("repo_cache_concurrent_catch2_");
    ConnectionPool pool(dbPath.string());
    REQUIRE(pool.initialize().has_value());
    MetadataRepository repo(pool);

    auto id = repo.insertDocument(mk("/cache/concurrent.md", "HC"));
    REQUIRE(id.has_value());

    std::atomic<bool> start{false};
    std::atomic<int> failures{0};
    std::vector<std::thread> threads;
    threads.reserve(8);

    for (int i = 0; i < 8; ++i) {
        threads.emplace_back([&]() {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (int iter = 0; iter < 200; ++iter) {
                auto result = repo.findDocumentByExactPath("/cache/concurrent.md");
                if (!result || !result.value().has_value() || result.value()->sha256Hash != "HC") {
                    failures.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }

    start.store(true, std::memory_order_release);
    for (auto& thread : threads) {
        thread.join();
    }

    CHECK((failures.load(std::memory_order_relaxed) == 0));

    pool.shutdown();
    std::error_code ec;
    std::filesystem::remove(dbPath, ec);
}

TEST_CASE("MetadataRepository: searchCandidates matches search top-K and caches independently",
          "[unit][metadata][search][cache]") {
    auto dbPath = tempDbPath("repo_search_candidates_catch2_");
    ConnectionPool pool(dbPath.string());
    REQUIRE(pool.initialize().has_value());
    MetadataRepository repo(pool);

    for (int i = 0; i < 6; ++i) {
        auto doc = mk("/docs/cell_" + std::to_string(i) + ".txt", "SH" + std::to_string(i));
        auto id = repo.insertDocument(doc);
        REQUIRE(id.has_value());
        std::string content =
            "interleukin cytokine signaling pathway document " + std::to_string(i);
        REQUIRE(repo.indexDocumentContent(id.value(), doc.sha256Hash, content, "text/plain")
                    .has_value());
    }

    auto full = repo.search("cytokine signaling", 3, 0);
    REQUIRE(full.has_value());
    REQUIRE(full.value().results.size() == 3);
    CHECK(full.value().totalCount == 6);

    auto cand = repo.searchCandidates("cytokine signaling", 3, 0);
    REQUIRE(cand.has_value());
    REQUIRE(cand.value().results.size() == 3);
    // searchCandidates skips the bounded COUNT(*) query when returning a full page.
    CHECK(cand.value().totalCount == 3);

    for (size_t i = 0; i < 3; ++i) {
        const auto& a = full.value().results[i];
        const auto& b = cand.value().results[i];
        CHECK(a.document.id == b.document.id);
        CHECK(a.document.filePath == b.document.filePath);
        CHECK(a.document.fileName == b.document.fileName);
        CHECK(a.document.sha256Hash == b.document.sha256Hash);
        CHECK(a.snippet == b.snippet);
        CHECK(a.score == b.score);
    }

    // Second call exercises the shared_ptr query cache hit path.
    auto candCached = repo.searchCandidates("cytokine signaling", 3, 0);
    REQUIRE(candCached.has_value());
    REQUIRE(candCached.value().results.size() == 3);
    CHECK(candCached.value().results[0].document.sha256Hash ==
          cand.value().results[0].document.sha256Hash);

    // Strict-AND searchCandidates (:cand) and NL-OR searchCandidates (:cand_or) must NOT alias
    // in the query cache for a sparse natural-language query.
    auto strictMiss =
        repo.searchCandidates("who should study cytokine pathways", 3, 0, std::nullopt, false);
    REQUIRE(strictMiss.has_value());
    CHECK(strictMiss.value().results.empty());

    auto nlOrHit =
        repo.searchCandidates("who should study cytokine pathways", 3, 0, std::nullopt, true);
    REQUIRE(nlOrHit.has_value());
    CHECK(nlOrHit.value().results.size() == 3);

    auto strictStillMiss =
        repo.searchCandidates("who should study cytokine pathways", 3, 0, std::nullopt, false);
    REQUIRE(strictStillMiss.has_value());
    CHECK(strictStillMiss.value().results.empty());

    pool.shutdown();
    std::error_code ec;
    std::filesystem::remove(dbPath, ec);
}

TEST_CASE("MetadataRepository: batch/session deletes purge FTS5 and invalidate search cache",
          "[unit][metadata][search][cache][fts5]") {
    auto dbPath = tempDbPath("repo_delete_fts_cache_catch2_");
    ConnectionPool pool(dbPath.string());
    REQUIRE(pool.initialize().has_value());
    MetadataRepository repo(pool);

    std::vector<int64_t> ids;
    for (int i = 0; i < 3; ++i) {
        auto doc = mk("/fts/doc_" + std::to_string(i) + ".txt", "FH" + std::to_string(i));
        auto id = repo.insertDocument(doc);
        REQUIRE(id.has_value());
        ids.push_back(id.value());
        REQUIRE(repo.indexDocumentContent(id.value(), doc.sha256Hash,
                                          "quasar pulsar magnetar " + std::to_string(i),
                                          "text/plain")
                    .has_value());
    }
    REQUIRE(
        repo.setMetadata(ids[2], "session_id", MetadataValue(std::string("sess-del"))).has_value());

    // Prime the FTS query cache.
    auto initial = repo.search("quasar pulsar", 10, 0);
    REQUIRE(initial.has_value());
    REQUIRE(initial.value().results.size() == 3);

    // Empty docIds filter must fail closed (return 0 results, not unfiltered corpus).
    auto emptyFiltered = repo.search("quasar pulsar", 10, 0, std::vector<int64_t>{});
    REQUIRE(emptyFiltered.has_value());
    CHECK(emptyFiltered.value().results.empty());

    // Batch delete must remove FTS5 rows and invalidate cached search results.
    REQUIRE(repo.deleteDocumentsBatch({ids[0], ids[1]}).has_value());
    auto afterBatch = repo.search("quasar pulsar", 10, 0);
    REQUIRE(afterBatch.has_value());
    REQUIRE(afterBatch.value().results.size() == 1);
    CHECK(afterBatch.value().results[0].document.id == ids[2]);

    // Session delete must remove FTS5 rows and invalidate cached search results.
    auto deletedSession = repo.deleteDocumentsBySessionId("sess-del");
    REQUIRE(deletedSession.has_value());
    CHECK(deletedSession.value() == 1);
    auto afterSession = repo.search("quasar pulsar", 10, 0);
    REQUIRE(afterSession.has_value());
    CHECK(afterSession.value().results.empty());

    pool.shutdown();
    std::error_code ec;
    std::filesystem::remove(dbPath, ec);
}

TEST_CASE("MetadataRepository: getChangeSequence advances on mutations and TTL expiry",
          "[metadata][cache][etag][catch2]") {
    const auto dbPath = tempDbPath("change_seq_test");
    ConnectionPoolConfig cfg;
    cfg.minConnections = 1;
    cfg.maxConnections = 2;
    ConnectionPool pool(dbPath.string(), cfg);
    REQUIRE(pool.initialize().has_value());

    MetadataRepository repo(pool);
    const uint64_t seq0 = repo.getChangeSequence();

    auto doc = mk("/seq/item.txt", "seq_hash_1");
    auto idRes = repo.insertDocument(doc);
    REQUIRE(idRes.has_value());
    doc.id = idRes.value();
    const uint64_t seq1 = repo.getChangeSequence();
    CHECK(seq1 > seq0);

    // Unchanged reads do not advance sequence.
    CHECK(repo.getChangeSequence() == seq1);

    REQUIRE(repo.setMetadata(doc.id, "owner", MetadataValue("agent-1")).has_value());
    const uint64_t seq2 = repo.getChangeSequence();
    CHECK(seq2 > seq1);

    doc.fileSize = 256;
    REQUIRE(repo.updateDocument(doc).has_value());
    const uint64_t seq3 = repo.getChangeSequence();
    CHECK(seq3 > seq2);

    // Insert a document expiring in 2 seconds; once wall clock crosses expires_at,
    // getChangeSequence() must advance without any explicit write.
    auto ttlDoc = mk("/seq/ephemeral.txt", "seq_hash_ttl");
    const auto nowSec = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
    ttlDoc.expiresAt = nowSec + std::chrono::seconds(2);
    REQUIRE(repo.insertDocument(ttlDoc).has_value());
    REQUIRE(std::chrono::system_clock::now() < *ttlDoc.expiresAt);
    const uint64_t seqBeforeExpiry = repo.getChangeSequence();
    CHECK(seqBeforeExpiry > seq3);

    std::this_thread::sleep_until(*ttlDoc.expiresAt + std::chrono::milliseconds(100));
    const uint64_t seqAfterExpiry = repo.getChangeSequence();
    CHECK(seqAfterExpiry > seqBeforeExpiry);
    // Stable again after expiry is accounted for.
    CHECK(repo.getChangeSequence() == seqAfterExpiry);

    // Session bulk delete must also advance the change sequence.
    auto sessDoc = mk("/seq/session_item.txt", "seq_hash_sess");
    auto sessIdRes = repo.insertDocument(sessDoc);
    REQUIRE(sessIdRes.has_value());
    REQUIRE(
        repo.setMetadata(sessIdRes.value(), "session_id", MetadataValue("sess-seq")).has_value());
    const uint64_t seqBeforeSessDel = repo.getChangeSequence();
    auto sessDeleted = repo.deleteDocumentsBySessionId("sess-seq");
    REQUIRE(sessDeleted.has_value());
    CHECK(sessDeleted.value() == 1);
    const uint64_t seqAfterSessDel = repo.getChangeSequence();
    CHECK(seqAfterSessDel > seqBeforeSessDel);

    REQUIRE(repo.deleteDocument(doc.id).has_value());
    CHECK(repo.getChangeSequence() > seqAfterSessDel);

    pool.shutdown();
    std::error_code ec;
    std::filesystem::remove(dbPath, ec);
}

TEST_CASE("MetadataRepository: change listeners fire outside lock and support unsubscribe",
          "[metadata][cache][wait][catch2]") {
    const auto dbPath = tempDbPath("change_listener_test");
    ConnectionPoolConfig cfg;
    cfg.minConnections = 1;
    cfg.maxConnections = 2;
    ConnectionPool pool(dbPath.string(), cfg);
    REQUIRE(pool.initialize().has_value());

    MetadataRepository repo(pool);
    std::vector<uint64_t> seen;
    uint64_t selfRemoveId = 0;
    std::atomic<int> selfRemoveCalls{0};

    const uint64_t watchId = repo.addChangeListener([&](uint64_t seq) { seen.push_back(seq); });
    REQUIRE(watchId != 0);

    // Re-entrant removal from inside callback must not deadlock (callbacks run outside lock).
    selfRemoveId = repo.addChangeListener([&](uint64_t) {
        selfRemoveCalls.fetch_add(1, std::memory_order_relaxed);
        repo.removeChangeListener(selfRemoveId);
    });
    REQUIRE(selfRemoveId != 0);

    auto doc = mk("/wait/item.txt", "wait_hash_1");
    auto idRes = repo.insertDocument(doc);
    REQUIRE(idRes.has_value());
    REQUIRE(seen.size() == 1);
    CHECK(seen.back() == repo.getChangeSequence());
    CHECK(selfRemoveCalls.load() == 1);

    REQUIRE(repo.setMetadata(idRes.value(), "status", MetadataValue("open")).has_value());
    REQUIRE(seen.size() == 2);
    CHECK(seen[1] > seen[0]);
    CHECK(selfRemoveCalls.load() == 1); // Already unsubscribed itself

    // Next expiry epoch tracks TTL docs.
    CHECK(repo.getNextExpiryEpoch() == 0);
    auto ttlDoc = mk("/wait/lease.txt", "wait_hash_ttl");
    const auto futureExp =
        std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now()) +
        std::chrono::seconds(30);
    ttlDoc.expiresAt = futureExp;
    REQUIRE(repo.insertDocument(ttlDoc).has_value());
    CHECK(repo.getNextExpiryEpoch() ==
          std::chrono::duration_cast<std::chrono::seconds>(futureExp.time_since_epoch()).count());
    REQUIRE(seen.size() == 3);

    repo.removeChangeListener(watchId);
    REQUIRE(repo.deleteDocument(idRes.value()).has_value());
    CHECK(seen.size() == 3); // No further callbacks after removeChangeListener

    pool.shutdown();
    std::error_code ec;
    std::filesystem::remove(dbPath, ec);
}

TEST_CASE("MetadataRepository: TTL expiry listener does not deadlock and concurrent register/bump "
          "is TSAN-clean",
          "[metadata][cache][wait][tsan][catch2]") {
    const auto dbPath = tempDbPath("change_listener_stress");
    ConnectionPoolConfig cfg;
    cfg.minConnections = 1;
    cfg.maxConnections = 4;
    ConnectionPool pool(dbPath.string(), cfg);
    REQUIRE(pool.initialize().has_value());

    MetadataRepository repo(pool);

    // 1. Re-entrant getChangeSequence() inside listener triggered by TTL expiry must not deadlock
    //    on nextExpiryRefreshMutex_.
    std::atomic<uint64_t> expiryObservedSeq{0};
    const uint64_t expListenerId = repo.addChangeListener([&](uint64_t seq) {
        // Re-entering getChangeSequence() here would deadlock if bumpChangeSequence ran under
        // nextExpiryRefreshMutex_.
        const uint64_t inside = repo.getChangeSequence();
        if (inside >= seq) {
            expiryObservedSeq.store(inside, std::memory_order_release);
        }
    });
    auto ttlDoc = mk("/wait/exp_reentrant.txt", "wait_exp_reentrant_hash");
    ttlDoc.expiresAt = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now()) +
                       std::chrono::seconds(2);
    REQUIRE(repo.insertDocument(ttlDoc).has_value());
    const uint64_t beforeExp = repo.getChangeSequence();
    std::this_thread::sleep_until(*ttlDoc.expiresAt + std::chrono::milliseconds(100));
    CHECK_FALSE(repo.tryGetChangeSequence().has_value());
    const uint64_t afterExp = repo.getChangeSequence();
    CHECK(afterExp > beforeExp);
    CHECK(expiryObservedSeq.load(std::memory_order_acquire) >= afterExp);
    CHECK(repo.tryGetChangeSequence().has_value());
    repo.removeChangeListener(expListenerId);

    // 2. Concurrent writers + listener churn (TSAN race & Dekker coverage).
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> callbacks{0};
    std::thread listenerThread([&]() {
        for (int i = 0; i < 64 && !stop.load(std::memory_order_acquire); ++i) {
            const uint64_t id = repo.addChangeListener(
                [&](uint64_t) { callbacks.fetch_add(1, std::memory_order_relaxed); });
            std::this_thread::yield();
            repo.removeChangeListener(id);
        }
    });
    std::thread writerThread([&]() {
        for (int i = 0; i < 32; ++i) {
            auto d = mk("/wait/stress_" + std::to_string(i) + ".txt",
                        "wait_stress_hash_" + std::to_string(i));
            (void)repo.insertDocument(d);
        }
        stop.store(true, std::memory_order_release);
    });
    writerThread.join();
    listenerThread.join();
    CHECK(repo.getChangeSequence() > afterExp);

    pool.shutdown();
    std::error_code ec;
    std::filesystem::remove(dbPath, ec);
}

TEST_CASE("MetadataRepository: immutable path heads, locked metadata keys, reserved namespace, "
          "and atomic active-lease caps",
          "[metadata][integrity][lease-cap][catch2]") {
    using yams::ErrorCode;
    const auto dbPath = tempDbPath("integrity_lease_cap_test");
    ConnectionPoolConfig cfg;
    cfg.minConnections = 1;
    cfg.maxConnections = 4;
    ConnectionPool pool(dbPath.string(), cfg);
    REQUIRE(pool.initialize().has_value());

    MetadataRepository repo(pool);

    SECTION("reserved yams:* namespace is rejected by setMetadataBatchCas") {
        auto doc = mk("/notes/reserved.txt", "reserved_hash_1");
        auto idRes = repo.insertDocumentWithMetadataCas(doc, {{"owner", MetadataValue("swarm-1")}},
                                                        "none", nullptr, false, true);
        REQUIRE(idRes.has_value());
        auto bad =
            repo.setMetadataBatchCas(idRes.value(), {{"yams:immutable", MetadataValue("1")}}, {});
        REQUIRE_FALSE(bad.has_value());
        CHECK(bad.error().code == ErrorCode::PermissionDenied);
    }

    SECTION("immutable head blocks CAS overwrite, non-CAS overwrite, metadata edit, and retire "
            "until TTL expiry") {
        auto doc = mk("/r25/finding-1", "finding_hash_1");
        const auto expTime =
            std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now()) +
            std::chrono::seconds(2);
        doc.expiresAt = expTime;
        auto idRes = repo.insertDocumentWithMetadataCas(
            doc,
            {{"owner", MetadataValue("swarm-1")},
             {"status", MetadataValue("open")},
             {std::string(kImmutableMetadataKey), MetadataValue("1")}},
            "none", nullptr, false, true);
        REQUIRE(idRes.has_value());
        CHECK(repo.isPathImmutable("/r25/finding-1").value());
        CHECK(repo.isDocumentImmutable(idRes.value()).value());

        // CAS overwrite even with matching expectHash is denied.
        auto overwriteDoc = mk("/r25/finding-1", "finding_hash_tampered");
        auto casOverwrite =
            repo.insertDocumentWithMetadataCas(overwriteDoc, {{"status", MetadataValue("refuted")}},
                                               "finding_hash_1", nullptr, false, true);
        REQUIRE_FALSE(casOverwrite.has_value());
        CHECK(casOverwrite.error().code == ErrorCode::PermissionDenied);

        // Non-CAS path-head overwrite is denied.
        auto nonCasDoc = mk("/r25/finding-1", "finding_hash_tampered_2");
        auto nonCasId = repo.insertDocument(nonCasDoc);
        REQUIRE(nonCasId.has_value());
        auto nonCasHead = repo.recordDocumentPath(nonCasDoc, nonCasId.value(),
                                                  {{"status", MetadataValue("refuted")}});
        REQUIRE_FALSE(nonCasHead.has_value());
        CHECK(nonCasHead.error().code == ErrorCode::PermissionDenied);

        // Metadata update is denied.
        auto metaEdit =
            repo.setMetadataBatchCas(idRes.value(), {{"status", MetadataValue("refuted")}}, {});
        REQUIRE_FALSE(metaEdit.has_value());
        CHECK(metaEdit.error().code == ErrorCode::PermissionDenied);

        // Path retirement is denied while active.
        auto retireRes = repo.retireDocumentPath("/r25/finding-1");
        REQUIRE_FALSE(retireRes.has_value());
        CHECK(retireRes.error().code == ErrorCode::PermissionDenied);

        // Once TTL expires, immutability lifts cleanly.
        std::this_thread::sleep_until(expTime + std::chrono::milliseconds(100));
        CHECK_FALSE(repo.isPathImmutable("/r25/finding-1").value());
        CHECK_FALSE(repo.isDocumentImmutable(idRes.value()).value());
        auto afterExp = repo.insertDocumentWithMetadataCas(
            mk("/r25/finding-1", "finding_hash_after_ttl"), {{"status", MetadataValue("reopened")}},
            "none", nullptr, false, true);
        REQUIRE(afterExp.has_value());
    }

    SECTION("locked metadata keys block tampering on update and path overwrite while permitting "
            "other edits") {
        auto doc = mk("/r25/finding-locked", "locked_hash_1");
        auto idRes = repo.insertDocumentWithMetadataCas(
            doc,
            {{"owner", MetadataValue("swarm-1")},
             {"status", MetadataValue("open")},
             {std::string(kLockedKeysMetadataKey), MetadataValue("owner")}},
            "none", nullptr, false, true);
        REQUIRE(idRes.has_value());

        // Unlocked key update succeeds.
        REQUIRE(
            repo.setMetadataBatchCas(idRes.value(), {{"status", MetadataValue("confirmed")}}, {})
                .has_value());

        // Locked key update is denied.
        auto spoof =
            repo.setMetadataBatchCas(idRes.value(), {{"owner", MetadataValue("swarm-2")}}, {});
        REQUIRE_FALSE(spoof.has_value());
        CHECK(spoof.error().code == ErrorCode::PermissionDenied);

        // Overwrite trying to change owner is denied.
        auto badOverwrite = repo.insertDocumentWithMetadataCas(
            mk("/r25/finding-locked", "locked_hash_2"), {{"owner", MetadataValue("swarm-2")}},
            "locked_hash_1", nullptr, false, true);
        REQUIRE_FALSE(badOverwrite.has_value());
        CHECK(badOverwrite.error().code == ErrorCode::PermissionDenied);

        // Overwrite trying to inject a locked-but-absent key is denied.
        auto absentLockDoc = mk("/r25/finding-absent-lock", "absent_lock_hash_1");
        auto absentId = repo.insertDocumentWithMetadataCas(
            absentLockDoc,
            {{"status", MetadataValue("open")},
             {std::string(kLockedKeysMetadataKey), MetadataValue("owner")}},
            "none", nullptr, false, true);
        REQUIRE(absentId.has_value());
        auto injectLocked = repo.insertDocumentWithMetadataCas(
            mk("/r25/finding-absent-lock", "absent_lock_hash_2"),
            {{"owner", MetadataValue("attacker")}}, "absent_lock_hash_1", nullptr, false, true);
        REQUIRE_FALSE(injectLocked.has_value());
        CHECK(injectLocked.error().code == ErrorCode::PermissionDenied);

        // Overwrite preserving owner succeeds AND retains lock on the new head.
        auto okOverwrite = repo.insertDocumentWithMetadataCas(
            mk("/r25/finding-locked", "locked_hash_3"),
            {{"owner", MetadataValue("swarm-1")}, {"status", MetadataValue("v2")}}, "locked_hash_1",
            nullptr, false, true);
        REQUIRE(okOverwrite.has_value());
        auto spoofAfterOverwrite = repo.setMetadataBatchCas(
            okOverwrite.value(), {{"owner", MetadataValue("swarm-9")}}, {});
        REQUIRE_FALSE(spoofAfterOverwrite.has_value());
        CHECK(spoofAfterOverwrite.error().code == ErrorCode::PermissionDenied);
    }

    SECTION("active lease cap enforces atomic limit under concurrency and releases on retire/TTL") {
        ActiveLeaseCap cap;
        cap.maxActive = 2;
        cap.pathPrefix = "lease/";
        cap.metadataFilters = {{"owner", "swarm-2"}};

        // 8 concurrent threads race to claim 8 distinct lease/lane-* paths for swarm-2 with cap=2.
        std::atomic<int> succeeded{0};
        std::atomic<int> capExhausted{0};
        std::mutex winMu;
        std::string heldPath;
        std::string heldHash;
        std::vector<std::thread> threads;
        for (int i = 0; i < 8; ++i) {
            threads.emplace_back([&, i]() {
                auto d =
                    mk("/lease/lane-" + std::to_string(i), "lease_race_hash_" + std::to_string(i));
                d.expiresAt =
                    std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now()) +
                    std::chrono::seconds(2);
                auto r = repo.insertDocumentWithMetadataCas(
                    d, {{"owner", MetadataValue("swarm-2")}}, "none", nullptr, false, true, cap);
                if (r) {
                    succeeded.fetch_add(1, std::memory_order_relaxed);
                    std::lock_guard<std::mutex> lk(winMu);
                    if (heldPath.empty()) {
                        heldPath = d.filePath;
                        heldHash = d.sha256Hash;
                    }
                } else if (r.error().code == ErrorCode::ResourceExhausted) {
                    capExhausted.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
        for (auto& t : threads) {
            t.join();
        }
        CHECK(succeeded.load() == 2);
        CHECK(capExhausted.load() == 6);

        // Different owner is unaffected by swarm-2's cap.
        ActiveLeaseCap otherCap = cap;
        otherCap.metadataFilters = {{"owner", "swarm-1"}};
        auto otherRes = repo.insertDocumentWithMetadataCas(
            mk("/lease/lane-other", "lease_other_hash"), {{"owner", MetadataValue("swarm-1")}},
            "none", nullptr, false, true, otherCap);
        REQUIRE(otherRes.has_value());

        // Different prefix is unaffected (leases under lease/ do not count against notes/).
        ActiveLeaseCap notesCap = cap;
        notesCap.pathPrefix = "notes/";
        auto nonLease = repo.insertDocumentWithMetadataCas(mk("/notes/unrelated", "unrelated_hash"),
                                                           {{"owner", MetadataValue("swarm-2")}},
                                                           "none", nullptr, false, true, notesCap);
        REQUIRE(nonLease.has_value());

        // Prefix normalization handles ./lease/ and lease// and does not match leases/.
        ActiveLeaseCap dotSlashCap = cap;
        dotSlashCap.pathPrefix = "./lease//";
        auto dotSlashBlocked = repo.insertDocumentWithMetadataCas(
            mk("/lease/lane-dotslash", "lease_dotslash_hash"),
            {{"owner", MetadataValue("swarm-2")}}, "none", nullptr, false, true, dotSlashCap);
        REQUIRE_FALSE(dotSlashBlocked.has_value());
        CHECK(dotSlashBlocked.error().code == ErrorCode::ResourceExhausted);

        ActiveLeaseCap leasesCap = cap;
        leasesCap.pathPrefix = "leases";
        auto leasesAllowed = repo.insertDocumentWithMetadataCas(
            mk("/leases/other", "leases_other_hash"), {{"owner", MetadataValue("swarm-2")}}, "none",
            nullptr, false, true, leasesCap);
        REQUIRE(leasesAllowed.has_value());

        // Self-renewal of an already-held lease path succeeds even while at cap=2.
        REQUIRE_FALSE(heldPath.empty());
        auto renewDoc = mk(heldPath, "lease_renew_hash");
        renewDoc.expiresAt =
            std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now()) +
            std::chrono::seconds(2);
        auto renewRes = repo.insertDocumentWithMetadataCas(
            renewDoc, {{"owner", MetadataValue("swarm-2")}}, heldHash, nullptr, false, true, cap);
        REQUIRE(renewRes.has_value());

        // After TTL expiry (2s), swarm-2 can claim again cleanly.
        std::this_thread::sleep_for(std::chrono::milliseconds(2200));
        auto postTtl = repo.insertDocumentWithMetadataCas(
            mk("/lease/lane-after-ttl", "lease_after_ttl_hash"),
            {{"owner", MetadataValue("swarm-2")}}, "none", nullptr, false, true, cap);
        REQUIRE(postTtl.has_value());
    }

    pool.shutdown();
    std::error_code ec;
    std::filesystem::remove(dbPath, ec);
}

TEST_CASE("MetadataRepositoryCache: unfiltered countDocuments cache invalidates on writes and TTL",
          "[unit][metadata][cache]") {
    auto dbPath = tempDbPath("repo_count_cache_catch2_");
    ConnectionPool pool(dbPath.string());
    REQUIRE(pool.initialize().has_value());
    MetadataRepository repo(pool);

    DocumentQueryOptions unfilteredPathOpts;
    unfilteredPathOpts.usePathLocations = true;
    unfilteredPathOpts.currentPathsOnly = false;
    unfilteredPathOpts.includeExpired = false;

    DocumentQueryOptions includeExpiredOpts = unfilteredPathOpts;
    includeExpiredOpts.includeExpired = true;

    DocumentQueryOptions filteredOpts = unfilteredPathOpts;
    filteredOpts.extension = ".md";

    auto c0 = repo.countDocuments(unfilteredPathOpts);
    REQUIRE(c0.has_value());
    CHECK(c0.value() == 0);

    auto id1 = repo.insertDocument(mk("/cnt/a.md", "CNT_H1"));
    REQUIRE(id1.has_value());
    auto id2 = repo.insertDocument(mk("/cnt/b.txt", "CNT_H2"));
    REQUIRE(id2.has_value());

    // Write immediately invalidates cached count.
    auto c1 = repo.countDocuments(unfilteredPathOpts);
    REQUIRE(c1.has_value());
    CHECK(c1.value() == 2);
    // Repeated call serves exact cached count.
    auto c1Repeat = repo.countDocuments(unfilteredPathOpts);
    REQUIRE(c1Repeat.has_value());
    CHECK(c1Repeat.value() == 2);

    // Filtered query must never hit unfiltered cache.
    auto cMd = repo.countDocuments(filteredOpts);
    REQUIRE(cMd.has_value());
    CHECK(cMd.value() == 1);

    // Delete invalidates cached count.
    REQUIRE(repo.deleteDocument(id2.value()).has_value());
    auto c2 = repo.countDocuments(unfilteredPathOpts);
    REQUIRE(c2.has_value());
    CHECK(c2.value() == 1);

    // TTL expiry invalidates non-expired count while includeExpired stays constant.
    auto expDoc = mk("/cnt/ephemeral.txt", "CNT_H3");
    expDoc.expiresAt = floor<seconds>(system_clock::now()) + seconds(2);
    auto id3 = repo.insertDocument(expDoc);
    REQUIRE(id3.has_value());

    REQUIRE(repo.countDocuments(unfilteredPathOpts).value() == 2);
    REQUIRE(repo.countDocuments(includeExpiredOpts).value() == 2);

    std::this_thread::sleep_for(milliseconds(2200));
    CHECK(repo.countDocuments(unfilteredPathOpts).value() == 1);
    CHECK(repo.countDocuments(includeExpiredOpts).value() == 2);

    pool.shutdown();
    std::error_code ec;
    std::filesystem::remove(dbPath, ec);
}
