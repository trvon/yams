// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <yams/api/content_store_builder.h>
#include <yams/app/services/services.hpp>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/metadata_insert_writer.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/versioning_util.h>

#include "../../common/test_helpers_catch2.h"

using namespace yams;
using namespace yams::api;
using namespace yams::app::services;
using namespace yams::metadata;

namespace {

struct VersioningHarness {
    VersioningHarness() : versioningEnv("YAMS_ENABLE_VERSIONING", std::string{"1"}) {
        testDir = yams::test::make_temp_dir("yams_ver_inv_");
        dbPath = testDir / "metadata.db";

        ConnectionPoolConfig poolConfig;
        poolConfig.maxConnections = 4;
        pool = std::make_shared<ConnectionPool>(dbPath.string(), poolConfig);
        REQUIRE(pool->initialize().has_value());

        repo = std::make_shared<MetadataRepository>(*pool);
        insertWriter = std::make_shared<MetadataInsertWriter>(repo);

        ContentStoreBuilder builder;
        auto storeRes = builder.withStoragePath(testDir / "storage")
                            .withChunkSize(65536)
                            .withCompression(false)
                            .withDeduplication(true)
                            .build();
        REQUIRE(storeRes.has_value());
        store = std::shared_ptr<IContentStore>(std::move(storeRes.value()));

        AppContext ctx;
        ctx.store = store;
        ctx.metadataRepo = repo;
        ctx.metadataInsertWriter = insertWriter;
        docService = makeDocumentService(ctx);
    }

    ~VersioningHarness() {
        if (insertWriter) {
            insertWriter->shutdown();
        }
        docService.reset();
        insertWriter.reset();
        repo.reset();
        store.reset();
        pool.reset();
        std::error_code ec;
        std::filesystem::remove_all(testDir, ec);
    }

    Result<StoreDocumentResponse>
    storeContent(const std::string& key, const std::string& content,
                 std::optional<std::string> expectHash = std::nullopt) {
        StoreDocumentRequest req;
        req.name = key;
        req.content = content;
        req.mimeType = "text/plain";
        req.noEmbeddings = true;
        req.expectHash = std::move(expectHash);
        return docService->store(req);
    }

    Result<StoreDocumentResponse>
    storeFileWithName(const std::string& fileName, const std::string& key,
                      const std::string& content,
                      std::optional<std::string> expectHash = std::nullopt) {
        const auto filePath = testDir / fileName;
        {
            std::ofstream out(filePath, std::ios::binary | std::ios::trunc);
            REQUIRE(out.good());
            out << content;
        }
        StoreDocumentRequest req;
        req.path = filePath.string();
        req.name = key;
        req.mimeType = "text/plain";
        req.noEmbeddings = true;
        req.expectHash = std::move(expectHash);
        return docService->store(req);
    }

    Result<std::string> fetchVersion(const std::string& key, uint64_t version) {
        RetrieveDocumentRequest req;
        req.name = key;
        req.version = version;
        req.includeContent = true;
        req.raw = true;
        auto res = docService->retrieve(req);
        if (!res) {
            return res.error();
        }
        REQUIRE(res.value().document.has_value());
        REQUIRE(res.value().document->content.has_value());
        return *res.value().document->content;
    }

    struct HeadRow {
        int64_t documentId{0};
        int64_t revision{0};
        bool deleted{false};
    };

    std::unordered_map<std::string, HeadRow> queryPathHeads() {
        std::unordered_map<std::string, HeadRow> out;
        Database db;
        REQUIRE(db.open(dbPath.string(), ConnectionMode::ReadOnly).has_value());
        auto stmtRes =
            db.prepare("SELECT file_path, document_id, revision, deleted FROM document_path_heads");
        REQUIRE(stmtRes.has_value());
        auto& stmt = stmtRes.value();
        while (true) {
            auto step = stmt.step();
            REQUIRE(step.has_value());
            if (!step.value()) {
                break;
            }
            out[stmt.getString(0)] =
                HeadRow{stmt.getInt64(1), stmt.getInt64(2), stmt.getInt(3) != 0};
        }
        return out;
    }

    std::vector<std::pair<int64_t, int64_t>> queryVersionOfEdges() {
        std::vector<std::pair<int64_t, int64_t>> edges;
        Database db;
        REQUIRE(db.open(dbPath.string(), ConnectionMode::ReadOnly).has_value());
        auto stmtRes = db.prepare("SELECT parent_id, child_id FROM document_relationships "
                                  "WHERE relationship_type = 'version_of'");
        REQUIRE(stmtRes.has_value());
        auto& stmt = stmtRes.value();
        while (true) {
            auto step = stmt.step();
            REQUIRE(step.has_value());
            if (!step.value()) {
                break;
            }
            edges.emplace_back(stmt.getInt64(0), stmt.getInt64(1));
        }
        return edges;
    }

    void assertAllInvariants(
        const std::map<std::string, std::map<int64_t, std::string>>& expectedLiveVersionsByKey,
        const std::set<std::string>& liveKeys) {
        // 1 & 2: Per live canonical series_key: exactly 1 is_latest=true, strictly monotonic
        // version numbers, and head version == document_path_heads.revision.
        const auto heads = queryPathHeads();

        for (const auto& key : liveKeys) {
            auto headIt = heads.find(key);
            REQUIRE(headIt != heads.end());
            REQUIRE_FALSE(headIt->second.deleted);

            const auto headDocRes = repo->getDocument(headIt->second.documentId);
            REQUIRE(headDocRes.has_value());
            REQUIRE(headDocRes.value().has_value());
            const bool headIsCanonical = (headDocRes.value()->filePath == key);

            DocumentQueryOptions seriesOpts;
            seriesOpts.metadataFilters.emplace_back("series_key", key);
            seriesOpts.currentPathsOnly = false;
            auto seriesDocsRes = repo->queryDocuments(seriesOpts);
            REQUIRE(seriesDocsRes.has_value());

            std::vector<int64_t> ids;
            ids.reserve(seriesDocsRes.value().size());
            for (const auto& d : seriesDocsRes.value()) {
                ids.push_back(d.id);
            }
            auto metaRes = repo->getMetadataForDocuments(ids);
            REQUIRE(metaRes.has_value());

            int latestCount = 0;
            int64_t latestVersion = 0;
            int64_t latestDocId = 0;
            std::set<int64_t> seenVersions;
            for (const auto& d : seriesDocsRes.value()) {
                const auto mIt = metaRes.value().find(d.id);
                REQUIRE(mIt != metaRes.value().end());
                const auto verIt = mIt->second.find("version");
                REQUIRE(verIt != mIt->second.end());
                const int64_t ver = verIt->second.asInteger();
                REQUIRE(ver >= 1);
                // Strictly distinct/monotonic versions per series
                REQUIRE(seenVersions.insert(ver).second);

                if (const auto latIt = mIt->second.find("is_latest");
                    latIt != mIt->second.end() && latIt->second.asBoolean()) {
                    ++latestCount;
                    latestVersion = ver;
                    latestDocId = d.id;
                }
            }

            if (headIsCanonical) {
                REQUIRE(latestCount == 1);
                REQUIRE(latestDocId == headIt->second.documentId);
                REQUIRE(latestVersion == headIt->second.revision);
            } else {
                // Head is an alias pointing to a blob owned by another key.
                REQUIRE(latestCount == 0);
            }

            // 5: Every retained version in this live key's canonical history must fetch exact
            // bytes.
            if (auto expIt = expectedLiveVersionsByKey.find(key);
                expIt != expectedLiveVersionsByKey.end()) {
                for (const auto& [ver, expectedBytes] : expIt->second) {
                    if (seenVersions.count(ver) > 0) {
                        auto fetched = fetchVersion(key, static_cast<uint64_t>(ver));
                        REQUIRE(fetched.has_value());
                        CHECK(fetched.value() == expectedBytes);
                    }
                }
            }
        }

        // 3: VersionOf graph is acyclic and has no self-loops.
        const auto edges = queryVersionOfEdges();
        std::unordered_map<int64_t, std::vector<int64_t>> adj;
        std::unordered_set<int64_t> nodes;
        for (const auto& [parent, child] : edges) {
            REQUIRE(parent != child); // No self-loops
            adj[parent].push_back(child);
            nodes.insert(parent);
            nodes.insert(child);
        }
        // 3-color DFS cycle detection: 0 = unvisited, 1 = visiting, 2 = done
        std::unordered_map<int64_t, int> color;
        auto dfs = [&](auto& self, int64_t u) -> bool {
            color[u] = 1;
            if (auto it = adj.find(u); it != adj.end()) {
                for (int64_t v : it->second) {
                    if (color[v] == 1) {
                        return false; // cycle detected
                    }
                    if (color[v] == 0 && !self(self, v)) {
                        return false;
                    }
                }
            }
            color[u] = 2;
            return true;
        };
        for (int64_t node : nodes) {
            if (color[node] == 0) {
                REQUIRE(dfs(dfs, node));
            }
        }
    }

    yams::test::ScopedEnvVar versioningEnv;
    std::filesystem::path testDir;
    std::filesystem::path dbPath;
    std::shared_ptr<ConnectionPool> pool;
    std::shared_ptr<MetadataRepository> repo;
    std::shared_ptr<MetadataInsertWriter> insertWriter;
    std::shared_ptr<IContentStore> store;
    std::shared_ptr<IDocumentService> docService;
};

} // namespace

TEST_CASE("CAS overwrite maintains version metadata, VersionOf edge, and pruneVersions visibility",
          "[versioning][cas][metadata][catch2]") {
    VersioningHarness h;
    const std::string key = "r19/swarm12/x";

    auto r1 = h.storeContent(key, "cas payload v1", std::string{"none"});
    REQUIRE(r1.has_value());
    const std::string h1 = r1.value().hash;
    const int64_t id1 = r1.value().documentId;

    // Matching CAS overwrite -> v2
    auto r2 = h.storeContent(key, "cas payload v2", h1);
    REQUIRE(r2.has_value());
    const std::string h2 = r2.value().hash;
    const int64_t id2 = r2.value().documentId;
    REQUIRE(id2 != id1);

    // Matching CAS overwrite -> v3
    auto r3 = h.storeContent(key, "cas payload v3", h2);
    REQUIRE(r3.has_value());
    const int64_t id3 = r3.value().documentId;
    REQUIRE(id3 != id2);

    // Conflicting CAS overwrite fails without mutating state
    auto conflict = h.storeContent(key, "stale write", h1);
    REQUIRE_FALSE(conflict.has_value());
    CHECK(conflict.error().code == ErrorCode::Conflict);

    // Verify metadata on v1, v2, v3
    auto m1 = h.repo->getAllMetadata(id1);
    auto m2 = h.repo->getAllMetadata(id2);
    auto m3 = h.repo->getAllMetadata(id3);
    REQUIRE(m1.has_value());
    REQUIRE(m2.has_value());
    REQUIRE(m3.has_value());

    CHECK(m1.value().at("version").asInteger() == 1);
    CHECK_FALSE(m1.value().at("is_latest").asBoolean());
    CHECK(m1.value().at("series_key").asString() == key);

    CHECK(m2.value().at("version").asInteger() == 2);
    CHECK_FALSE(m2.value().at("is_latest").asBoolean());
    CHECK(m2.value().at("series_key").asString() == key);

    CHECK(m3.value().at("version").asInteger() == 3);
    CHECK(m3.value().at("is_latest").asBoolean());
    CHECK(m3.value().at("series_key").asString() == key);

    // Verify VersionOf chain: id1 -> id2 -> id3
    const auto edges = h.queryVersionOfEdges();
    CHECK(std::find(edges.begin(), edges.end(), std::make_pair(id1, id2)) != edges.end());
    CHECK(std::find(edges.begin(), edges.end(), std::make_pair(id2, id3)) != edges.end());

    // Verify --version fetch returns exact bytes for each version
    CHECK(h.fetchVersion(key, 1).value() == "cas payload v1");
    CHECK(h.fetchVersion(key, 2).value() == "cas payload v2");
    CHECK(h.fetchVersion(key, 3).value() == "cas payload v3");

    // Verify pruneVersions(keepLatest=1) prunes v1 and v2 and keeps v3
    PruneVersionsRequest pruneReq;
    pruneReq.keepLatest = 1;
    pruneReq.seriesKey = key;
    pruneReq.dryRun = false;
    auto pruned = h.docService->pruneVersions(pruneReq);
    REQUIRE(pruned.has_value());
    CHECK(pruned.value().deleted.size() == 2);

    // v3 still readable; v1 and v2 are gone
    CHECK(h.fetchVersion(key, 3).value() == "cas payload v3");
    auto missingV1 = h.fetchVersion(key, 1);
    REQUIRE_FALSE(missingV1.has_value());
    CHECK(missingV1.error().code == ErrorCode::NotFound);
}

TEST_CASE("Identical-hash CAS re-add does not create self-loop or clear is_latest",
          "[versioning][cas][dedup][catch2]") {
    VersioningHarness h;
    const std::string key = "r19/swarm12/dedup";

    auto r1 = h.storeContent(key, "identical bytes", std::string{"none"});
    REQUIRE(r1.has_value());
    const std::string h1 = r1.value().hash;
    const int64_t id1 = r1.value().documentId;

    auto r2 = h.storeContent(key, "identical bytes", h1);
    REQUIRE(r2.has_value());
    CHECK(r2.value().documentId == id1);

    auto m1 = h.repo->getAllMetadata(id1);
    REQUIRE(m1.has_value());
    CHECK(m1.value().at("version").asInteger() == 1);
    CHECK(m1.value().at("is_latest").asBoolean());

    const auto edges = h.queryVersionOfEdges();
    for (const auto& [parent, child] : edges) {
        CHECK(parent != child);
    }
    CHECK(edges.empty());
}

TEST_CASE("storeBatch revert (v1 -> v2 -> v1) keeps VersionOf graph acyclic",
          "[versioning][batch][acyclic][catch2]") {
    VersioningHarness h;
    const std::string key = "r19/swarm12/batch_revert";

    auto r1 = h.storeContent(key, "batch v1 payload");
    REQUIRE(r1.has_value());
    auto r2 = h.storeContent(key, "batch v2 payload");
    REQUIRE(r2.has_value());
    REQUIRE(r1.value().documentId != r2.value().documentId);

    // Revert key back to v1 content via storeBatch alongside another item so storeBatch takes
    // the multi-item batch path rather than delegating to store().
    StoreDocumentRequest revertReq;
    revertReq.name = key;
    revertReq.content = "batch v1 payload";
    revertReq.mimeType = "text/plain";
    revertReq.noEmbeddings = true;

    StoreDocumentRequest otherReq;
    otherReq.name = "r19/swarm12/batch_other";
    otherReq.content = "other batch payload";
    otherReq.mimeType = "text/plain";
    otherReq.noEmbeddings = true;

    auto batchRes = h.docService->storeBatch({revertReq, otherReq});
    REQUIRE(batchRes.size() == 2);
    REQUIRE(batchRes[0].has_value());
    REQUIRE(batchRes[1].has_value());
    CHECK(batchRes[0].value().documentId == r1.value().documentId);

    // Must have v1 -> v2, and MUST NOT have backward edge v2 -> v1 (no 2-cycle).
    const auto edges = h.queryVersionOfEdges();
    CHECK(std::find(edges.begin(), edges.end(),
                    std::make_pair(r1.value().documentId, r2.value().documentId)) != edges.end());
    CHECK(std::find(edges.begin(), edges.end(),
                    std::make_pair(r2.value().documentId, r1.value().documentId)) == edges.end());
    h.assertAllInvariants({}, {key, "r19/swarm12/batch_other"});
}

TEST_CASE("Shared-hash blob across two keys is protected from pruneVersions",
          "[versioning][prune][shared-hash][catch2]") {
    VersioningHarness h;
    const std::string sharedBytes = "shared payload across keys";

    auto k1v1 = h.storeContent("r19/swarm12/k1", sharedBytes);
    REQUIRE(k1v1.has_value());
    auto k2v1 = h.storeContent("r19/swarm12/k2", sharedBytes);
    REQUIRE(k2v1.has_value());
    REQUIRE(k1v1.value().hash == k2v1.value().hash);

    // Supersede k1 via CAS overwrite
    auto k1v2 = h.storeContent("r19/swarm12/k1", "new payload for k1", k1v1.value().hash);
    REQUIRE(k1v2.has_value());

    // Prune k1 to keepLatest=1: k1v1's blob is STILL referenced by live k2, so it must NOT be
    // deleted!
    PruneVersionsRequest pruneReq;
    pruneReq.keepLatest = 1;
    pruneReq.dryRun = false;
    auto pruned = h.docService->pruneVersions(pruneReq);
    REQUIRE(pruned.has_value());
    CHECK(pruned.value().deleted.empty());

    // k2 must still retrieve the exact shared bytes!
    RetrieveDocumentRequest getK2;
    getK2.name = "r19/swarm12/k2";
    getK2.includeContent = true;
    getK2.raw = true;
    auto k2Res = h.docService->retrieve(getK2);
    REQUIRE(k2Res.has_value());
    REQUIRE(k2Res.value().document.has_value());
    REQUIRE(k2Res.value().document->content.has_value());
    CHECK(*k2Res.value().document->content == sharedBytes);
}

TEST_CASE("collectDocumentVersionHistory isolates slash-qualified keys from same-basename siblings",
          "[versioning][history][metadata][catch2]") {
    VersioningHarness h;

    REQUIRE(h.storeContent("r19/swarm12/x", "target v1").has_value());
    REQUIRE(h.storeContent("other/dir/x", "sibling v1").has_value());
    REQUIRE(h.storeContent("r19/swarm12/x", "target v2").has_value());

    auto hist = collectDocumentVersionHistory(*h.repo, "r19/swarm12/x");
    REQUIRE(hist.has_value());
    REQUIRE(hist.value().size() == 2);
    CHECK(hist.value()[0].version == 1);
    CHECK(hist.value()[1].version == 2);
    CHECK(hist.value()[0].document.filePath == "r19/swarm12/x");
    CHECK(hist.value()[1].document.filePath == "r19/swarm12/x");

    auto v1Hash = resolveDocumentVersionHash(*h.repo, "r19/swarm12/x", 1);
    auto v2Hash = resolveDocumentVersionHash(*h.repo, "r19/swarm12/x", 2);
    auto v3Hash = resolveDocumentVersionHash(*h.repo, "r19/swarm12/x", 3);
    REQUIRE(v1Hash.has_value());
    REQUIRE(v2Hash.has_value());
    CHECK(v1Hash.value() != v2Hash.value());
    REQUIRE_FALSE(v3Hash.has_value());
    CHECK(v3Hash.error().code == ErrorCode::NotFound);
    CHECK(v3Hash.error().message.find("2 version(s) available") != std::string::npos);
}

TEST_CASE("Stateful seeded versioning invariants state machine (220 operations)",
          "[versioning][invariants][property][catch2]") {
    VersioningHarness h;

    const std::vector<std::string> keys = {
        "r19/swarm12/x", "r19/swarm12/y", "team/alpha/spec.md", "notes.txt", "plain_key",
    };

    std::mt19937_64 rng(0x5A17BEEF2026ULL);
    std::uniform_int_distribution<std::size_t> keyDist(0, keys.size() - 1);
    std::uniform_int_distribution<int> opDist(0, 99);
    std::uniform_int_distribution<std::size_t> keepDist(1, 3);

    std::set<std::string> liveKeys;
    std::unordered_map<std::string, std::string> liveHeadHash;
    std::unordered_map<std::string, std::string> liveHeadBytes;
    std::map<std::string, std::map<int64_t, std::string>> expectedVersionsByKey;
    int64_t payloadSeq = 0;

    auto nextUniquePayload = [&](const std::string& key) {
        return "payload:" + key + ":seq=" + std::to_string(++payloadSeq);
    };

    constexpr int kTotalSteps = 220;
    for (int step = 0; step < kTotalSteps; ++step) {
        const std::string& key = keys[keyDist(rng)];
        const int op = opDist(rng);
        const bool isLive = liveKeys.count(key) > 0;

        if (op < 25) {
            // Non-CAS store (create or overwrite with fresh content)
            const std::string content = nextUniquePayload(key);
            auto res = h.storeContent(key, content);
            REQUIRE(res.has_value());
            liveKeys.insert(key);
            liveHeadHash[key] = res.value().hash;
            liveHeadBytes[key] = content;
            const auto heads = h.queryPathHeads();
            expectedVersionsByKey[key][heads.at(key).revision] = content;
        } else if (op < 50) {
            // CAS store: matching expectHash (or "none" if absent)
            const std::string content = nextUniquePayload(key);
            const std::string expect = isLive ? liveHeadHash.at(key) : std::string{"none"};
            auto res = h.storeContent(key, content, expect);
            INFO("step=" << step << " key=" << key << " isLive=" << isLive << " expect=" << expect
                         << " err=" << (res ? "" : res.error().message));
            REQUIRE(res.has_value());
            liveKeys.insert(key);
            liveHeadHash[key] = res.value().hash;
            liveHeadBytes[key] = content;
            const auto heads = h.queryPathHeads();
            expectedVersionsByKey[key][heads.at(key).revision] = content;
        } else if (op < 62) {
            // Conflicting CAS store (must fail with Conflict and not mutate state)
            const std::string wrongExpect = isLive ? std::string{"none"} : std::string(64, '0');
            auto res = h.storeContent(key, nextUniquePayload(key), wrongExpect);
            REQUIRE_FALSE(res.has_value());
            CHECK(res.error().code == ErrorCode::Conflict);
        } else if (op < 72 && isLive) {
            // Identical-content re-add (alternating CAS and non-CAS)
            const std::string& sameContent = liveHeadBytes.at(key);
            std::optional<std::string> expect =
                (step % 2 == 0) ? std::optional<std::string>{liveHeadHash.at(key)} : std::nullopt;
            auto res = h.storeContent(key, sameContent, expect);
            REQUIRE(res.has_value());
            CHECK(res.value().hash == liveHeadHash.at(key));
        } else if (op < 80 && !liveKeys.empty()) {
            // Shared-hash store: copy another live key's content to this key
            const std::string& srcKey = *liveKeys.begin();
            if (srcKey != key) {
                const std::string& sharedBytes = liveHeadBytes.at(srcKey);
                std::optional<std::string> expect =
                    (step % 2 == 0) ? std::optional<std::string>{isLive ? liveHeadHash.at(key)
                                                                        : std::string{"none"}}
                                    : std::nullopt;
                auto res = h.storeContent(key, sharedBytes, expect);
                REQUIRE(res.has_value());
                liveKeys.insert(key);
                liveHeadHash[key] = res.value().hash;
                liveHeadBytes[key] = sharedBytes;
            }
        } else if (op < 90 && isLive) {
            // Delete live key
            DeleteByNameRequest delReq;
            delReq.name = key;
            delReq.force = true;
            auto delRes = h.docService->deleteByName(delReq);
            REQUIRE(delRes.has_value());
            liveKeys.erase(key);
            liveHeadHash.erase(key);
            liveHeadBytes.erase(key);
        } else {
            // Prune versions (keepLatest = K in {1, 2, 3})
            const std::size_t keepK = keepDist(rng);
            PruneVersionsRequest pruneReq;
            pruneReq.keepLatest = keepK;
            pruneReq.dryRun = false;
            auto pruneRes = h.docService->pruneVersions(pruneReq);
            REQUIRE(pruneRes.has_value());

            // Invariant 4: Every live key's head blob must remain readable after prune!
            for (const auto& liveKey : liveKeys) {
                RetrieveDocumentRequest getReq;
                getReq.name = liveKey;
                getReq.includeContent = true;
                getReq.raw = true;
                auto got = h.docService->retrieve(getReq);
                REQUIRE(got.has_value());
                REQUIRE(got.value().document.has_value());
                REQUIRE(got.value().document->content.has_value());
                CHECK(*got.value().document->content == liveHeadBytes.at(liveKey));
            }
        }

        h.assertAllInvariants(expectedVersionsByKey, liveKeys);
    }
}

TEST_CASE("Concurrent non-CAS stores to same path produce monotonic versions and single latest",
          "[versioning][concurrency][metadata][catch2]") {
    VersioningHarness h;

    const std::string logicalPath = "concurrent/series/doc.txt";
    auto initial = h.storeContent(logicalPath, "initial v1 payload");
    REQUIRE(initial.has_value());

    constexpr int kThreads = 4;
    constexpr int kStoresPerThread = 6;

    std::mutex startMutex;
    std::condition_variable startCv;
    int readyCount = 0;
    bool go = false;

    std::atomic<int> failures{0};
    std::vector<std::thread> workers;
    workers.reserve(kThreads);

    for (int t = 0; t < kThreads; ++t) {
        workers.emplace_back([&, t]() {
            {
                std::unique_lock<std::mutex> lock(startMutex);
                ++readyCount;
                startCv.notify_all();
                startCv.wait(lock, [&]() { return go; });
            }
            for (int i = 0; i < kStoresPerThread; ++i) {
                const std::string payload =
                    "thread=" + std::to_string(t) + ":iter=" + std::to_string(i);
                auto res = h.storeContent(logicalPath, payload);
                if (!res.has_value()) {
                    failures.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }

    {
        std::unique_lock<std::mutex> lock(startMutex);
        startCv.wait(lock, [&]() { return readyCount == kThreads; });
        go = true;
    }
    startCv.notify_all();

    for (auto& w : workers) {
        w.join();
    }

    REQUIRE(failures.load() == 0);

    auto histRes = collectDocumentVersionHistory(*h.repo, logicalPath);
    REQUIRE(histRes.has_value());
    const auto& hist = histRes.value();
    constexpr std::size_t kExpectedTotal = 1 + (kThreads * kStoresPerThread);
    REQUIRE(hist.size() == kExpectedTotal);

    std::vector<int64_t> ids;
    ids.reserve(hist.size());
    for (std::size_t i = 0; i < hist.size(); ++i) {
        CHECK(hist[i].version == static_cast<int64_t>(i + 1));
        ids.push_back(hist[i].document.id);
    }

    auto metaRes = h.repo->getMetadataForDocuments(ids);
    REQUIRE(metaRes.has_value());

    int latestCount = 0;
    int64_t latestVersion = 0;
    for (const auto& entry : hist) {
        const auto docMetaIt = metaRes.value().find(entry.document.id);
        REQUIRE(docMetaIt != metaRes.value().end());
        const auto latestIt = docMetaIt->second.find("is_latest");
        REQUIRE(latestIt != docMetaIt->second.end());
        if (latestIt->second.asBoolean()) {
            ++latestCount;
            latestVersion = entry.version;
        }
    }
    CHECK(latestCount == 1);
    CHECK(latestVersion == static_cast<int64_t>(kExpectedTotal));
}

TEST_CASE("Canonical overwrite after head-delete and intermediate alias keeps revision aligned",
          "[versioning][alias][revision][metadata][catch2]") {
    VersioningHarness h;

    const std::string targetKey = "r19/swarm12/x";
    const std::string otherKey = "team/alpha/spec.md";

    REQUIRE(h.storeContent(targetKey, "x v1").has_value());
    REQUIRE(h.storeContent(targetKey, "x v2").has_value());
    REQUIRE(h.storeContent(targetKey, "x v3").has_value());
    REQUIRE(h.storeContent(otherKey, "shared alias payload").has_value());

    // Delete head of targetKey (v3), cascade-deleting document_path_heads while v1 and v2 remain.
    DeleteByNameRequest delReq;
    delReq.name = targetKey;
    delReq.force = true;
    REQUIRE(h.docService->deleteByName(delReq).has_value());

    // Store an alias at targetKey pointing to otherKey's blob; this re-creates document_path_heads
    // with revision=1 while targetKey's historical canonical rows have max version 2.
    REQUIRE(h.storeContent(targetKey, "shared alias payload").has_value());
    h.assertAllInvariants({}, {targetKey, otherKey});

    // Non-CAS canonical overwrite at targetKey assigns version=3; document_path_heads.revision
    // must advance to 3 rather than lagging at 2.
    REQUIRE(h.storeContent(targetKey, "x v3 revived").has_value());
    h.assertAllInvariants({{targetKey, {{1, "x v1"}, {2, "x v2"}, {3, "x v3 revived"}}}},
                          {targetKey, otherKey});
}

TEST_CASE("Non-CAS and CAS shared-hash alias clears prior canonical is_latest",
          "[versioning][alias][is_latest][metadata][catch2]") {
    VersioningHarness h;

    const std::string keyA = "r19/swarm12/alpha";
    const std::string keyB = "notes.txt";
    const std::string payloadB = "shared payload owned by notes.txt";

    // Store keyA v1 & v2, and keyB v1.
    REQUIRE(h.storeContent(keyA, "alpha v1").has_value());
    REQUIRE(h.storeContent(keyA, "alpha v2").has_value());
    auto resB = h.storeContent(keyB, payloadB);
    REQUIRE(resB.has_value());

    // Non-CAS store at keyA with keyB's exact bytes (shared-hash alias).
    auto aliasRes = h.storeContent(keyA, payloadB);
    REQUIRE(aliasRes.has_value());
    CHECK(aliasRes.value().documentId == resB.value().documentId);

    const auto heads = h.queryPathHeads();
    REQUIRE(heads.count(keyA) == 1);
    CHECK_FALSE(heads.at(keyA).deleted);
    CHECK(heads.at(keyA).documentId == resB.value().documentId);

    // Verify keyA's canonical rows have latestCount == 0 via assertAllInvariants.
    h.assertAllInvariants({}, {keyA, keyB});

    // Verify retrieve by logical name returns keyB's bytes.
    RetrieveDocumentRequest getReq;
    getReq.name = keyA;
    getReq.includeContent = true;
    getReq.raw = true;
    auto got = h.docService->retrieve(getReq);
    REQUIRE(got.has_value());
    REQUIRE(got.value().document.has_value());
    REQUIRE(got.value().document->content.has_value());
    CHECK(*got.value().document->content == payloadB);

    // Also test post-retirement alias re-creation (both non-CAS and CAS expectHash="none"):
    // keyC owns a blob that keyD aliases, then keyC is deleted (retiring document_path_heads[keyC]
    // while keyC's canonical row stays alive for keyD), then keyC is re-created as an alias to
    // keyB.
    const std::string keyC = "r19/swarm12/retired_noncas";
    const std::string keyD = "r19/swarm12/holder_noncas";
    REQUIRE(h.storeContent(keyC, "shared retired payload 1").has_value());
    REQUIRE(h.storeContent(keyD, "shared retired payload 1").has_value());

    DeleteByNameRequest delC;
    delC.name = keyC;
    delC.force = true;
    REQUIRE(h.docService->deleteByName(delC).has_value());

    REQUIRE(h.storeContent(keyC, payloadB).has_value());
    h.assertAllInvariants({}, {keyA, keyB, keyC, keyD});

    const std::string keyE = "r19/swarm12/retired_cas";
    const std::string keyF = "r19/swarm12/holder_cas";
    REQUIRE(h.storeContent(keyE, "shared retired payload 2").has_value());
    REQUIRE(h.storeContent(keyF, "shared retired payload 2").has_value());

    DeleteByNameRequest delE;
    delE.name = keyE;
    delE.force = true;
    REQUIRE(h.docService->deleteByName(delE).has_value());

    REQUIRE(h.storeContent(keyE, payloadB, std::string{"none"}).has_value());
    h.assertAllInvariants({}, {keyA, keyB, keyC, keyD, keyE, keyF});
}

TEST_CASE("Alias resolveNameToHash returns path head after prune and same-second writes",
          "[versioning][alias][resolve][metadata][catch2]") {
    VersioningHarness h;

    const std::string keyA = "r19/swarm12/x";
    const std::string keyB = "notes.txt";
    const std::string payloadB = "payload:notes.txt:seq=105";

    // Store multiple canonical versions of keyA and a canonical version of keyB in the same second.
    REQUIRE(h.storeContent(keyA, "payload:x:v1").has_value());
    REQUIRE(h.storeContent(keyA, "payload:x:v2").has_value());
    auto resB = h.storeContent(keyB, payloadB);
    REQUIRE(resB.has_value());

    // Alias keyA to keyB's exact bytes.
    auto aliasRes = h.storeContent(keyA, payloadB);
    REQUIRE(aliasRes.has_value());
    CHECK(aliasRes.value().hash == resB.value().hash);

    // Prune versions (keepLatest = 1).
    PruneVersionsRequest pruneReq;
    pruneReq.keepLatest = 1;
    pruneReq.dryRun = false;
    auto pruneRes = h.docService->pruneVersions(pruneReq);
    REQUIRE(pruneRes.has_value());

    // resolveNameToHash and retrieve must resolve keyA authoritatively via document_path_heads to
    // keyB's hash/bytes rather than a stale canonical row of keyA.
    auto resolved = h.docService->resolveNameToHash(keyA);
    REQUIRE(resolved.has_value());
    CHECK(resolved.value() == resB.value().hash);

    RetrieveDocumentRequest getReq;
    getReq.name = keyA;
    getReq.includeContent = true;
    getReq.raw = true;
    auto got = h.docService->retrieve(getReq);
    REQUIRE(got.has_value());
    REQUIRE(got.value().document.has_value());
    REQUIRE(got.value().document->content.has_value());
    CHECK(*got.value().document->content == payloadB);

    h.assertAllInvariants({}, {keyA, keyB});
}

TEST_CASE("Mixing inline/stdin and file-backed stores under the same explicit --name shares one "
          "series",
          "[versioning][series_clone][metadata][catch2]") {
    VersioningHarness h;

    SECTION("Inline/stdin v1 followed by file-backed v2 with same --name") {
        const std::string key = "r25/finding-foo";
        auto v1 = h.storeContent(key, "v1 canonical\n");
        REQUIRE(v1.has_value());

        // Stale CAS from file-backed add must reject with Conflict against inline v1.
        auto staleCas = h.storeFileWithName("other.md", key, "v2 injected\n", std::string(64, '0'));
        REQUIRE_FALSE(staleCas.has_value());
        CHECK(staleCas.error().code == ErrorCode::Conflict);

        // Matching CAS from file-backed add against inline v1 must succeed and advance to v2.
        auto v2 = h.storeFileWithName("other.md", key, "v2 injected\n", v1.value().hash);
        REQUIRE(v2.has_value());
        CHECK(v2.value().hash != v1.value().hash);

        h.assertAllInvariants({{key, {{1, "v1 canonical\n"}, {2, "v2 injected\n"}}}}, {key});

        // Verify list(latestPerName = true) returns exactly 1 row for key at v2.
        ListDocumentsRequest listReq;
        listReq.latestPerName = true;
        auto listRes = h.docService->list(listReq);
        REQUIRE(listRes.has_value());
        REQUIRE(listRes.value().documents.size() == 1);
        CHECK(listRes.value().documents[0].name == key);
        CHECK(listRes.value().documents[0].hash == v2.value().hash);

        // Verify retrieve(name) returns v2 bytes.
        RetrieveDocumentRequest getReq;
        getReq.name = key;
        getReq.includeContent = true;
        getReq.raw = true;
        auto got = h.docService->retrieve(getReq);
        REQUIRE(got.has_value());
        REQUIRE(got.value().document.has_value());
        REQUIRE(got.value().document->content.has_value());
        CHECK(*got.value().document->content == "v2 injected\n");

        // Verify collectDocumentVersionHistory returns [v1, v2] in one series.
        auto histRes = collectDocumentVersionHistory(*h.repo, key);
        REQUIRE(histRes.has_value());
        REQUIRE(histRes.value().size() == 2);
        CHECK(histRes.value()[0].version == 1);
        CHECK(histRes.value()[0].document.sha256Hash == v1.value().hash);
        CHECK(histRes.value()[1].version == 2);
        CHECK(histRes.value()[1].document.sha256Hash == v2.value().hash);
    }

    SECTION("File-backed v1 followed by inline/stdin v2 with same --name") {
        const std::string key = "r25/finding-bar";
        auto v1 = h.storeFileWithName("first.md", key, "v1 from file\n");
        REQUIRE(v1.has_value());

        // Stale CAS from inline add must reject with Conflict against file-backed v1.
        auto staleCas = h.storeContent(key, "v2 from stdin\n", std::string(64, 'f'));
        REQUIRE_FALSE(staleCas.has_value());
        CHECK(staleCas.error().code == ErrorCode::Conflict);

        // Matching CAS from inline add against file-backed v1 must succeed and advance to v2.
        auto v2 = h.storeContent(key, "v2 from stdin\n", v1.value().hash);
        REQUIRE(v2.has_value());
        CHECK(v2.value().hash != v1.value().hash);

        h.assertAllInvariants({{key, {{1, "v1 from file\n"}, {2, "v2 from stdin\n"}}}}, {key});

        ListDocumentsRequest listReq;
        listReq.latestPerName = true;
        auto listRes = h.docService->list(listReq);
        REQUIRE(listRes.has_value());
        REQUIRE(listRes.value().documents.size() == 1);
        CHECK(listRes.value().documents[0].name == key);
        CHECK(listRes.value().documents[0].hash == v2.value().hash);

        RetrieveDocumentRequest getReq;
        getReq.name = key;
        getReq.includeContent = true;
        getReq.raw = true;
        auto got = h.docService->retrieve(getReq);
        REQUIRE(got.has_value());
        REQUIRE(got.value().document.has_value());
        REQUIRE(got.value().document->content.has_value());
        CHECK(*got.value().document->content == "v2 from stdin\n");

        auto histRes = collectDocumentVersionHistory(*h.repo, key);
        REQUIRE(histRes.has_value());
        REQUIRE(histRes.value().size() == 2);
        CHECK(histRes.value()[0].version == 1);
        CHECK(histRes.value()[0].document.sha256Hash == v1.value().hash);
        CHECK(histRes.value()[1].version == 2);
        CHECK(histRes.value()[1].document.sha256Hash == v2.value().hash);
    }
}

TEST_CASE("storeBatch with duplicate explicit --name versions items sequentially",
          "[versioning][batch][metadata][catch2]") {
    VersioningHarness h;

    const std::string key = "r25/batch-shared";
    const auto fileA = h.testDir / "batch_a.md";
    const auto fileB = h.testDir / "batch_b.md";
    {
        std::ofstream out(fileA, std::ios::binary | std::ios::trunc);
        REQUIRE(out.good());
        out << "batch v1 payload\n";
    }
    {
        std::ofstream out(fileB, std::ios::binary | std::ios::trunc);
        REQUIRE(out.good());
        out << "batch v2 payload\n";
    }

    StoreDocumentRequest req1;
    req1.path = fileA.string();
    req1.name = key;
    req1.mimeType = "text/plain";
    req1.noEmbeddings = true;

    StoreDocumentRequest req2;
    req2.path = fileB.string();
    req2.name = key;
    req2.mimeType = "text/plain";
    req2.noEmbeddings = true;

    auto results = h.docService->storeBatch({req1, req2});
    REQUIRE(results.size() == 2);
    REQUIRE(results[0].has_value());
    REQUIRE(results[1].has_value());
    CHECK(results[0].value().hash != results[1].value().hash);
    CHECK(results[0].value().documentId != results[1].value().documentId);

    h.assertAllInvariants({{key, {{1, "batch v1 payload\n"}, {2, "batch v2 payload\n"}}}}, {key});

    const auto heads = h.queryPathHeads();
    REQUIRE(heads.count(key) == 1);
    CHECK_FALSE(heads.at(key).deleted);
    CHECK(heads.at(key).revision == 2);
    CHECK(heads.at(key).documentId == results[1].value().documentId);

    RetrieveDocumentRequest getReq;
    getReq.name = key;
    getReq.includeContent = true;
    getReq.raw = true;
    auto got = h.docService->retrieve(getReq);
    REQUIRE(got.has_value());
    REQUIRE(got.value().document.has_value());
    REQUIRE(got.value().document->content.has_value());
    CHECK(*got.value().document->content == "batch v2 payload\n");
}
