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
