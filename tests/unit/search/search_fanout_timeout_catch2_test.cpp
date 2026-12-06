// Copyright 2025 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

// Lifetime of posted parallel fanout tasks (`text`, `path`, `tag`, `metadata`, `kg`) when
// `componentTimeout` elapses. Each posted task must own its inputs and output sidecars by value or
// `shared_ptr` so a late worker completion after `searchWithResponse` returns (and even after
// `SearchEngine` itself is destroyed or the stack frame is reused by a second search) writes only
// into state it owns and drops cleanly with zero UAF.

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include <boost/asio/thread_pool.hpp>

#include <yams/metadata/connection_pool.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/search/search_engine.h>
#include <yams/search/search_execution_context.h>

#include "tests/common/metadata_test_db.h"

using namespace yams;
using namespace yams::metadata;
using namespace yams::search;

// NOLINTBEGIN(cppcoreguidelines-avoid-do-while, readability-function-cognitive-complexity)

namespace {

constexpr auto kWorkerWait = std::chrono::seconds(10);

struct BarrierLatch {
    void arm() { armed.store(true, std::memory_order_release); }

    bool tripIfArmed() {
        if (!armed.exchange(false, std::memory_order_acq_rel)) {
            return false;
        }
        blockedThread = std::this_thread::get_id();
        reached.set_value();
        release.get_future().wait();
        return true;
    }

    void markCompleted() { completed.set_value(); }

    bool waitReached() {
        return reached.get_future().wait_for(kWorkerWait) == std::future_status::ready;
    }

    void unblock() {
        if (!unblocked.exchange(true, std::memory_order_acq_rel)) {
            release.set_value();
        }
    }

    bool waitCompleted() {
        return completed.get_future().wait_for(kWorkerWait) == std::future_status::ready;
    }

    std::atomic<bool> armed{false};
    std::atomic<bool> unblocked{false};
    std::thread::id blockedThread;
    std::promise<void> reached;
    std::promise<void> release;
    std::promise<void> completed;
};

/// Subclasses MetadataRepository to block `queryDocuments` (used by `path` and `metadata`),
/// `findDocumentsByTags` (used by `tag`), and `search` (used by `kg`) until released by the test.
class BlockingFanoutRepository final : public MetadataRepository {
public:
    explicit BlockingFanoutRepository(ConnectionPool& pool) : MetadataRepository(pool) {}

    Result<std::vector<DocumentInfo>> queryDocuments(const DocumentQueryOptions& options) override {
        if (options.containsFragment.has_value() && pathLatch.tripIfArmed()) {
            auto res = MetadataRepository::queryDocuments(options);
            pathLatch.markCompleted();
            return res;
        }
        if (options.extension.has_value() && metadataLatch.tripIfArmed()) {
            auto res = MetadataRepository::queryDocuments(options);
            metadataLatch.markCompleted();
            return res;
        }
        return MetadataRepository::queryDocuments(options);
    }

    Result<std::vector<DocumentInfo>> findDocumentsByTags(const std::vector<std::string>& tags,
                                                          bool matchAll = false) override {
        if (tagLatch.tripIfArmed()) {
            auto res = MetadataRepository::findDocumentsByTags(tags, matchAll);
            tagLatch.markCompleted();
            return res;
        }
        return MetadataRepository::findDocumentsByTags(tags, matchAll);
    }

    Result<SearchResults>
    search(const std::string& query, int limit = 50, int offset = 0,
           const std::optional<std::vector<int64_t>>& docIds = std::nullopt) override {
        if (kgSearchLatch.tripIfArmed()) {
            auto res = MetadataRepository::search(query, limit, offset, docIds);
            kgSearchLatch.markCompleted();
            return res;
        }
        return MetadataRepository::search(query, limit, offset, docIds);
    }

    BarrierLatch pathLatch;
    BarrierLatch metadataLatch;
    BarrierLatch tagLatch;
    BarrierLatch kgSearchLatch;
};

struct FanoutTimeoutFixture {
    explicit FanoutTimeoutFixture(std::size_t maxConnections = 4) {
        dbPath = yams::test::make_temp_sqlite_path("search_fanout_timeout_");
        ConnectionPoolConfig poolConfig;
        poolConfig.minConnections = 1;
        poolConfig.maxConnections = maxConnections;
        poolConfig.connectTimeout = std::chrono::seconds(10);
        pool = std::make_unique<ConnectionPool>(dbPath.string(), poolConfig);
        REQUIRE(pool->initialize().has_value());
        repo = std::make_shared<BlockingFanoutRepository>(*pool);
        auto kgResult = makeSqliteKnowledgeGraphStore(*pool, KnowledgeGraphStoreConfig{});
        REQUIRE(kgResult.has_value());
        kgStore = std::shared_ptr<KnowledgeGraphStore>(kgResult.value().release());

        addDocument("h1", "/corpus/alpha_note.txt", "alpha beta gamma content", {"work"});
        addDocument("h2", "/corpus/delta_note.txt", "delta epsilon zeta content", {"other"});

        // Populate a KG node + alias for "alpha" so `fanout.kg` reaches `metadataRepo->search()`.
        auto nodeIds = kgStore->upsertNodes({KGNode{
            .nodeKey = "ent:alpha", .label = std::string("alpha"), .type = std::string("entity")}});
        REQUIRE(nodeIds.has_value());
        REQUIRE(nodeIds.value().size() == 1u);
        REQUIRE(kgStore
                    ->addAlias(KGAlias{.nodeId = nodeIds.value()[0],
                                       .alias = std::string("alpha"),
                                       .source = std::string("test"),
                                       .confidence = 1.0f})
                    .has_value());
    }

    ~FanoutTimeoutFixture() {
        kgStore.reset();
        repo.reset();
        if (pool) {
            pool->shutdown();
        }
        pool.reset();
        yams::test::remove_sqlite_artifacts(dbPath);
    }

    void addDocument(const std::string& hash, const std::string& path, const std::string& content,
                     const std::vector<std::string>& tags) {
        DocumentInfo info;
        info.filePath = path;
        info.fileName = std::filesystem::path(path).filename().string();
        info.fileExtension = ".txt";
        info.fileSize = static_cast<int64_t>(content.size());
        info.sha256Hash = hash;
        info.mimeType = "text/plain";
        info.createdTime =
            std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
        info.modifiedTime = info.createdTime;
        info.indexedTime = info.createdTime;
        auto docId = repo->insertDocument(info);
        REQUIRE(docId.has_value());
        REQUIRE(repo->indexDocumentContent(docId.value(), info.fileName, content, "text/plain")
                    .has_value());
        for (const auto& tag : tags) {
            REQUIRE(repo->setMetadata(docId.value(), "tag:" + tag, MetadataValue(tag)).has_value());
        }
    }

    std::filesystem::path dbPath;
    std::unique_ptr<ConnectionPool> pool;
    std::shared_ptr<BlockingFanoutRepository> repo;
    std::shared_ptr<KnowledgeGraphStore> kgStore;
};

bool contains(const std::vector<std::string>& values, std::string_view needle) {
    return std::ranges::find(values, needle) != values.end();
}

SearchEngineConfig makeBaseConfig(std::chrono::milliseconds timeout) {
    SearchEngineConfig cfg;
    cfg.includeDebugInfo = true;
    cfg.enableParallelExecution = true;
    cfg.textWeight = 0.0F;
    cfg.simeonTextWeight = 0.0F;
    cfg.pathTreeWeight = 0.0F;
    cfg.kgWeight = 0.0F;
    cfg.vectorWeight = 0.0F;
    cfg.entityVectorWeight = 0.0F;
    cfg.tagWeight = 0.0F;
    cfg.metadataWeight = 0.0F;
    cfg.topologyRoutingMode = SearchEngineConfig::TopologyRoutingMode::Disabled;
    cfg.componentTimeout = timeout;
    return cfg;
}

} // namespace

TEST_CASE("Parallel fanout: timed-out path, tag, metadata, and kg legs outlive caller frame and "
          "engine cleanly",
          "[search][fanout][timeout][lifetime][catch2]") {
    FanoutTimeoutFixture fix(4);

    SearchExecutionContext context = defaultSearchExecutionContext();
    context.freshness.lexicalReady = true;
    context.freshness.vectorReady = true;
    context.freshness.kgReady = true;
    context.freshness.topologyReady = true;
    SearchExecutionContextGuard contextGuard(context);

    boost::asio::thread_pool workers(4);
    auto cfg = makeBaseConfig(std::chrono::milliseconds(50));
    cfg.pathTreeWeight = 0.25F;
    cfg.tagWeight = 0.25F;
    cfg.metadataWeight = 0.25F;
    cfg.kgWeight = 0.25F;

    auto engine = std::make_unique<SearchEngine>(fix.repo, nullptr, nullptr, fix.kgStore, cfg);
    engine->setExecutor(workers.get_executor());

    fix.repo->pathLatch.arm();
    fix.repo->tagLatch.arm();
    fix.repo->metadataLatch.arm();
    fix.repo->kgSearchLatch.arm();

    struct UnblockGuard {
        BlockingFanoutRepository* repo;
        ~UnblockGuard() {
            repo->pathLatch.unblock();
            repo->tagLatch.unblock();
            repo->metadataLatch.unblock();
            repo->kgSearchLatch.unblock();
        }
    } unblockGuard{fix.repo.get()};

    SearchParams params;
    params.limit = 4;
    params.tags = {"work"};
    params.extension = ".txt";

    // Run in a nested scope so all stack locals (query, params, response) are destroyed before
    // the blocked worker threads unblock.
    {
        std::string query = "alpha";
        auto response = engine->searchWithResponse(query, params);
        REQUIRE(response.has_value());
        CHECK(contains(response.value().timedOutComponents, "path"));
        CHECK(contains(response.value().timedOutComponents, "tag"));
        CHECK(contains(response.value().timedOutComponents, "metadata"));
        CHECK(contains(response.value().timedOutComponents, "kg"));
        CHECK(engine->getStatistics().timedOutQueries.load() == 4);
    }

    // All four workers are parked on executor threads while the search frame is already gone.
    REQUIRE(fix.repo->pathLatch.waitReached());
    REQUIRE(fix.repo->tagLatch.waitReached());
    REQUIRE(fix.repo->metadataLatch.waitReached());
    REQUIRE(fix.repo->kgSearchLatch.waitReached());
    CHECK(fix.repo->pathLatch.blockedThread != std::this_thread::get_id());
    CHECK(fix.repo->kgSearchLatch.blockedThread != std::this_thread::get_id());

    // Destroy SearchEngine itself before releasing the workers to prove zero raw-`this` captures.
    engine.reset();

    fix.repo->pathLatch.unblock();
    fix.repo->tagLatch.unblock();
    fix.repo->metadataLatch.unblock();
    fix.repo->kgSearchLatch.unblock();

    REQUIRE(fix.repo->pathLatch.waitCompleted());
    REQUIRE(fix.repo->tagLatch.waitCompleted());
    REQUIRE(fix.repo->metadataLatch.waitCompleted());
    REQUIRE(fix.repo->kgSearchLatch.waitCompleted());
    workers.join();
}

TEST_CASE("Parallel fanout: timed-out text leg owns its sidecars and outlives caller frame and "
          "engine cleanly",
          "[search][fanout][timeout][lifetime][catch2]") {
    // Single-connection pool lets us deterministically hold the DB connection while `fanout.text`
    // attempts `searchCandidates`, forcing `ComponentStatus::TimedOut` without sleeps.
    FanoutTimeoutFixture fix(1);

    SearchExecutionContext context = defaultSearchExecutionContext();
    context.freshness.lexicalReady = true;
    context.freshness.vectorReady = true;
    context.freshness.kgReady = true;
    context.freshness.topologyReady = true;
    SearchExecutionContextGuard contextGuard(context);

    std::promise<void> poolHeld;
    std::promise<void> releasePool;
    bool poolReleased = false;
    std::thread holder([&]() {
        auto res = fix.pool->withConnection([&](Database&) -> Result<void> {
            poolHeld.set_value();
            releasePool.get_future().wait();
            return Result<void>{};
        });
        (void)res;
    });
    struct HolderGuard {
        std::promise<void>& release;
        bool& released;
        std::thread& thread;
        ~HolderGuard() {
            if (!released) {
                released = true;
                release.set_value();
            }
            if (thread.joinable()) {
                thread.join();
            }
        }
    } holderGuard{releasePool, poolReleased, holder};
    REQUIRE(poolHeld.get_future().wait_for(kWorkerWait) == std::future_status::ready);

    boost::asio::thread_pool workers(2);
    auto cfg = makeBaseConfig(std::chrono::milliseconds(50));
    cfg.textWeight = 1.0F;

    auto engine = std::make_unique<SearchEngine>(fix.repo, nullptr, nullptr, fix.kgStore, cfg);
    engine->setExecutor(workers.get_executor());

    {
        SearchParams params;
        params.limit = 4;
        std::string query = "alpha beta";
        auto response = engine->searchWithResponse(query, params);
        REQUIRE(response.has_value());
        CHECK(contains(response.value().timedOutComponents, "text"));
        CHECK_FALSE(contains(response.value().contributingComponents, "text"));
        CHECK(response.value().results.empty());
        CHECK(engine->getStatistics().timedOutQueries.load() == 1);
    }

    // Destroy SearchEngine while `fanout.text` is still blocked inside `searchCandidates`.
    engine.reset();

    // Release the connection so `fanout.text` completes into its owned `TextFanoutState`.
    poolReleased = true;
    releasePool.set_value();
    holder.join();
    workers.join();

    // Subsequent fresh search works cleanly after the late completion finishes.
    auto followUpCfg = makeBaseConfig(std::chrono::milliseconds(0));
    followUpCfg.textWeight = 1.0F;
    SearchEngine followUp(fix.repo, nullptr, nullptr, fix.kgStore, followUpCfg);
    SearchParams params;
    params.limit = 4;
    auto second = followUp.searchWithResponse("alpha beta", params);
    REQUIRE(second.has_value());
    CHECK(second.value().timedOutComponents.empty());
    CHECK(contains(second.value().contributingComponents, "text"));
    REQUIRE_FALSE(second.value().results.empty());
    CHECK(second.value().results.front().document.sha256Hash == "h1");
}

// NOLINTEND(cppcoreguidelines-avoid-do-while, readability-function-cognitive-complexity)
