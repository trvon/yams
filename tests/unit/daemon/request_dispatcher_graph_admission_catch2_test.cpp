// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2024-2026 YAMS Project Contributors
//
// Regression coverage for Slice 3: graph write RPC admission (WriteCoordinator tryEnqueue
// backpressure
// + ResourceGovernor pressure check) and bounded KgIngest batch size.

#include <catch2/catch_test_macros.hpp>

#include <yams/daemon/components/DaemonLifecycleFsm.h>
#include <yams/daemon/components/RequestDispatcher.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/StateComponent.h>
#include <yams/daemon/components/WriteCoordinator.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>

#include <boost/asio.hpp>

#include <chrono>
#include <filesystem>
#include <future>
#include <memory>
#include <thread>

using namespace std::chrono_literals;
using namespace yams;
using namespace yams::daemon;

namespace {

struct GraphAdmissionFixture {
    std::filesystem::path tempDir;
    std::filesystem::path dbPath;
    DaemonConfig config;
    StateComponent state;
    DaemonLifecycleFsm lifecycle;
    std::unique_ptr<ServiceManager> svc;
    std::unique_ptr<RequestDispatcher> dispatcher;
    std::shared_ptr<metadata::ConnectionPool> pool;
    std::shared_ptr<metadata::MetadataRepository> repo;
    std::shared_ptr<metadata::KnowledgeGraphStore> kgStore;
    boost::asio::io_context writeIo;
    std::unique_ptr<boost::asio::executor_work_guard<boost::asio::io_context::executor_type>>
        writeWork;
    std::thread writeThread;

    GraphAdmissionFixture(WriteCoordinator::Config wcConfig, bool startWriter) {
        tempDir = std::filesystem::temp_directory_path() /
                  ("yams_graph_adm_" +
                   std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        std::filesystem::create_directories(tempDir);
        dbPath = tempDir / "yams.db";

        svc = std::make_unique<ServiceManager>(config, state, lifecycle);
        state.readiness.contentStoreReady.store(true, std::memory_order_release);
        state.readiness.metadataRepoReady.store(true, std::memory_order_release);

        metadata::ConnectionPoolConfig poolConfig{};
        poolConfig.minConnections = 1;
        poolConfig.maxConnections = 2;
        pool = std::make_shared<metadata::ConnectionPool>(dbPath.string(), poolConfig);
        REQUIRE(pool->initialize().has_value());

        repo = std::make_shared<metadata::MetadataRepository>(*pool);
        svc->__test_setMetadataRepo(repo);

        metadata::KnowledgeGraphStoreConfig kgConfig{};
        kgConfig.enable_alias_fts = true;
        kgConfig.enable_wal = false;
        auto kgRes = metadata::makeSqliteKnowledgeGraphStore(*pool, kgConfig);
        REQUIRE(kgRes.has_value());
        kgStore = std::shared_ptr<metadata::KnowledgeGraphStore>(std::move(kgRes).value());
        repo->setKnowledgeGraphStore(kgStore);

        auto wc = std::make_unique<WriteCoordinator>(writeIo, kgStore, repo, std::move(wcConfig));
        if (startWriter) {
            writeWork = std::make_unique<
                boost::asio::executor_work_guard<boost::asio::io_context::executor_type>>(
                writeIo.get_executor());
            writeThread = std::thread([this] { writeIo.run(); });
            wc->start();
        }
        svc->__test_setWriteCoordinator(std::move(wc));
        dispatcher = std::make_unique<RequestDispatcher>(nullptr, svc.get(), &state);
    }

    ~GraphAdmissionFixture() {
        ResourceGovernor::instance().testing_setPressureState(ResourcePressureLevel::Normal,
                                                              std::chrono::steady_clock::now());
        ResourceGovernor::instance().testing_updateScalingCaps(ResourcePressureLevel::Normal);
        if (svc) {
            svc->shutdown();
        }
        if (writeWork) {
            writeWork->reset();
        }
        writeIo.stop();
        if (writeThread.joinable()) {
            writeThread.join();
        }
        dispatcher.reset();
        svc.reset();
        kgStore.reset();
        repo.reset();
        pool.reset();
        std::error_code ec;
        std::filesystem::remove_all(tempDir, ec);
    }

    Response dispatch(Request req) {
        auto fut = boost::asio::co_spawn(
            svc->getCliExecutor(),
            [this, r = std::move(req)]() mutable -> boost::asio::awaitable<Response> {
                co_return co_await dispatcher->dispatch(r);
            },
            boost::asio::use_future);
        REQUIRE(fut.wait_for(5s) == std::future_status::ready);
        return fut.get();
    }
};

} // namespace

TEST_CASE("Graph write RPCs reject with ResourceExhausted when WriteCoordinator queue is full",
          "[daemon][graph][admission]") {
#ifdef _WIN32
    SKIP("Uses deterministic in-process executors; skipped on Windows for CI stability");
#endif

    WriteCoordinator::Config wcConfig;
    wcConfig.channelCapacity = 1;
    wcConfig.graphOpResultTimeout = 150ms;
    wcConfig.shutdownTimeout = 50ms;

    // Do not start the writer thread so the single-slot queue stays deterministically saturated.
    GraphAdmissionFixture fx(wcConfig, /*startWriter=*/false);
    ResourceGovernor::instance().testing_setPressureState(ResourcePressureLevel::Normal,
                                                          std::chrono::steady_clock::now());
    ResourceGovernor::instance().testing_updateScalingCaps(ResourcePressureLevel::Normal);

    // Seed two nodes directly so GraphLink / GraphUnlink endpoint resolution succeeds.
    metadata::KGNode srcNode;
    srcNode.nodeKey = "doc:src";
    srcNode.label = "src";
    srcNode.type = "document";
    REQUIRE(fx.kgStore->upsertNode(srcNode).has_value());
    metadata::KGNode dstNode;
    dstNode.nodeKey = "doc:dst";
    dstNode.label = "dst";
    dstNode.type = "document";
    REQUIRE(fx.kgStore->upsertNode(dstNode).has_value());

    // Fill the single queue slot.
    auto* coord = fx.svc->getWriteCoordinator();
    REQUIRE(coord != nullptr);
    auto filler = std::make_unique<WriteBatch>();
    filler->source = "test-filler";
    REQUIRE(coord->tryEnqueue(filler));

    // 1. KgIngestRequest
    {
        KgIngestRequest req;
        KgIngestNode n;
        n.nodeKey = "doc:overflow";
        n.label = "overflow";
        n.type = "document";
        req.nodes.push_back(std::move(n));
        auto resp = fx.dispatch(Request{std::in_place_type<KgIngestRequest>, std::move(req)});
        REQUIRE(std::holds_alternative<ErrorResponse>(resp));
        CHECK(std::get<ErrorResponse>(resp).code == ErrorCode::ResourceExhausted);
    }

    // 2. KgRemoveRequest
    {
        KgRemoveRequest req;
        req.ns = "testns";
        auto resp = fx.dispatch(Request{std::in_place_type<KgRemoveRequest>, std::move(req)});
        REQUIRE(std::holds_alternative<ErrorResponse>(resp));
        CHECK(std::get<ErrorResponse>(resp).code == ErrorCode::ResourceExhausted);
    }

    // 3. GraphLinkRequest
    {
        GraphLinkRequest req;
        req.src = "doc:src";
        req.dst = "doc:dst";
        req.relation = "cites";
        req.ns = "testns";
        auto resp = fx.dispatch(Request{std::in_place_type<GraphLinkRequest>, std::move(req)});
        REQUIRE(std::holds_alternative<ErrorResponse>(resp));
        CHECK(std::get<ErrorResponse>(resp).code == ErrorCode::ResourceExhausted);
    }

    // 4. GraphUnlinkRequest
    {
        GraphUnlinkRequest req;
        req.src = "doc:src";
        req.dst = "doc:dst";
        req.relation = "cites";
        req.ns = "testns";
        auto resp = fx.dispatch(Request{std::in_place_type<GraphUnlinkRequest>, std::move(req)});
        REQUIRE(std::holds_alternative<ErrorResponse>(resp));
        CHECK(std::get<ErrorResponse>(resp).code == ErrorCode::ResourceExhausted);
    }

    const auto stats = coord->getStats();
    CHECK(stats.forcedEnqueuesOverCapacity == 0);
    CHECK(stats.capacityRejections >= 4);
}

TEST_CASE("Graph write admission: Emergency pressure rejects ingest/link but allows remove/unlink",
          "[daemon][graph][admission]") {
#ifdef _WIN32
    SKIP("Uses deterministic in-process executors; skipped on Windows for CI stability");
#endif

    WriteCoordinator::Config wcConfig;
    wcConfig.channelCapacity = 16;
    GraphAdmissionFixture fx(wcConfig, /*startWriter=*/true);

    metadata::KGNode srcNode;
    srcNode.nodeKey = "doc:emg_src";
    srcNode.label = "src";
    srcNode.type = "document";
    REQUIRE(fx.kgStore->upsertNode(srcNode).has_value());
    metadata::KGNode dstNode;
    dstNode.nodeKey = "doc:emg_dst";
    dstNode.label = "dst";
    dstNode.type = "document";
    REQUIRE(fx.kgStore->upsertNode(dstNode).has_value());

    ResourceGovernor::instance().testing_setPressureState(ResourcePressureLevel::Emergency,
                                                          std::chrono::steady_clock::now());
    ResourceGovernor::instance().testing_updateScalingCaps(ResourcePressureLevel::Emergency);
    REQUIRE_FALSE(ResourceGovernor::instance().canAdmitWork());

    // Additive writes must be rejected under Emergency pressure.
    {
        KgIngestRequest req;
        KgIngestNode n;
        n.nodeKey = "doc:emg_blocked";
        n.label = "blocked";
        n.type = "document";
        req.nodes.push_back(std::move(n));
        auto resp = fx.dispatch(Request{std::in_place_type<KgIngestRequest>, std::move(req)});
        REQUIRE(std::holds_alternative<ErrorResponse>(resp));
        CHECK(std::get<ErrorResponse>(resp).code == ErrorCode::ResourceExhausted);
    }
    {
        GraphLinkRequest req;
        req.src = "doc:emg_src";
        req.dst = "doc:emg_dst";
        req.relation = "cites";
        req.ns = "testns";
        auto resp = fx.dispatch(Request{std::in_place_type<GraphLinkRequest>, std::move(req)});
        REQUIRE(std::holds_alternative<ErrorResponse>(resp));
        CHECK(std::get<ErrorResponse>(resp).code == ErrorCode::ResourceExhausted);
    }

    // Deletions remain allowed under Emergency pressure so callers can reclaim space.
    {
        KgRemoveRequest req;
        req.ns = "testns";
        req.dryRun = true;
        auto resp = fx.dispatch(Request{std::in_place_type<KgRemoveRequest>, std::move(req)});
        REQUIRE(std::holds_alternative<KgRemoveResponse>(resp));
    }
    {
        GraphUnlinkRequest req;
        req.src = "doc:emg_src";
        req.dst = "doc:emg_dst";
        req.relation = "cites";
        req.ns = "testns";
        req.dryRun = true;
        auto resp = fx.dispatch(Request{std::in_place_type<GraphUnlinkRequest>, std::move(req)});
        REQUIRE(std::holds_alternative<GraphUnlinkResponse>(resp));
    }
}

TEST_CASE("KgIngest enforces maxGraphIngestItemsPerOp at both dispatcher and WriteCoordinator",
          "[daemon][graph][admission]") {
#ifdef _WIN32
    SKIP("Uses deterministic in-process executors; skipped on Windows for CI stability");
#endif

    WriteCoordinator::Config wcConfig;
    wcConfig.channelCapacity = 16;
    wcConfig.maxGraphIngestItemsPerOp = 4;
    GraphAdmissionFixture fx(wcConfig, /*startWriter=*/true);

    ResourceGovernor::instance().testing_setPressureState(ResourcePressureLevel::Normal,
                                                          std::chrono::steady_clock::now());
    ResourceGovernor::instance().testing_updateScalingCaps(ResourcePressureLevel::Normal);

    auto* coord = fx.svc->getWriteCoordinator();
    REQUIRE(coord != nullptr);
    const auto enqueuedBefore = coord->getStats().batchesEnqueued;

    // 5 nodes > cap(4): rejected at dispatcher without enqueuing.
    {
        KgIngestRequest req;
        for (int i = 0; i < 5; ++i) {
            KgIngestNode n;
            n.nodeKey = "doc:cap_" + std::to_string(i);
            n.label = "cap";
            n.type = "document";
            req.nodes.push_back(std::move(n));
        }
        auto resp = fx.dispatch(Request{std::in_place_type<KgIngestRequest>, std::move(req)});
        REQUIRE(std::holds_alternative<ErrorResponse>(resp));
        CHECK(std::get<ErrorResponse>(resp).code == ErrorCode::InvalidArgument);
        CHECK(coord->getStats().batchesEnqueued == enqueuedBefore);
    }

    // 4 items (2 nodes + 1 edge + 1 alias) == cap(4): accepted and committed.
    {
        KgIngestRequest req;
        KgIngestNode n1;
        n1.nodeKey = "doc:ok_1";
        n1.label = "ok1";
        n1.type = "document";
        KgIngestNode n2;
        n2.nodeKey = "doc:ok_2";
        n2.label = "ok2";
        n2.type = "document";
        req.nodes.push_back(std::move(n1));
        req.nodes.push_back(std::move(n2));
        KgIngestEdge e;
        e.srcNodeKey = "doc:ok_1";
        e.dstNodeKey = "doc:ok_2";
        e.relation = "cites";
        req.edges.push_back(std::move(e));
        KgIngestAlias a;
        a.nodeKey = "doc:ok_1";
        a.alias = "ok-one";
        req.aliases.push_back(std::move(a));

        auto resp = fx.dispatch(Request{std::in_place_type<KgIngestRequest>, std::move(req)});
        REQUIRE(std::holds_alternative<KgIngestResponse>(resp));
        const auto& ingestResp = std::get<KgIngestResponse>(resp);
        CHECK(ingestResp.success);
        CHECK(ingestResp.nodesInserted == 2);
        CHECK(ingestResp.edgesInserted == 1);
        CHECK(ingestResp.aliasesInserted == 1);
    }

    // Defense-in-depth: direct oversized IngestGraphOp enqueued on WriteCoordinator settles with
    // InvalidArgument and writes nothing.
    {
        IngestGraphOp op;
        for (int i = 0; i < 5; ++i) {
            metadata::KGNode n;
            n.nodeKey = "doc:direct_over_" + std::to_string(i);
            n.label = "direct";
            n.type = "document";
            op.nodes.push_back(std::move(n));
        }
        auto completion = std::make_shared<GraphIngestCompletion>();
        auto fut = completion->promise.get_future();
        op.completion = completion;

        auto wb = std::make_unique<WriteBatch>();
        wb->source = "test-direct-oversized";
        wb->ops.emplace_back(std::move(op));
        REQUIRE(coord->tryEnqueue(wb));

        REQUIRE(fut.wait_for(5s) == std::future_status::ready);
        auto res = fut.get();
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == ErrorCode::InvalidArgument);
        auto stored = fx.kgStore->getNodeByKey("doc:direct_over_0");
        REQUIRE(stored.has_value());
        CHECK_FALSE(stored.value().has_value());
    }
}
