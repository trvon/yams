#include <catch2/catch_test_macros.hpp>

#include <yams/daemon/components/GraphComponent.h>
#include <yams/daemon/components/PostIngestQueue.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/components/WriteCoordinator.h>
#include <yams/metadata/connection_pool.h>
#include <yams/metadata/database.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/migration.h>
#include <yams/metadata/path_utils.h>

#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/cancellation_type.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/use_future.hpp>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <future>
#include <memory>
#include <optional>
#include <random>
#include <thread>

using yams::daemon::AddDeferredEdgesOp;
using yams::daemon::AddSymSpellTermsOp;
using yams::daemon::CompleteDocumentEmbeddingsByHashesOp;
using yams::daemon::DeferredEdgeOp;
using yams::daemon::DeleteOrphanedDocEntitiesOp;
using yams::daemon::DeleteOrphanedEdgesOp;
using yams::daemon::UpsertNodesOp;
using yams::daemon::WriteBatch;
using yams::daemon::WriteCoordinator;

namespace {

std::unique_ptr<WriteBatch> makeTermBatch(const std::string& term) {
    auto batch = std::make_unique<WriteBatch>();
    batch->source = "test/write_coordinator_capacity";
    batch->ops.emplace_back(AddSymSpellTermsOp{{term}});
    return batch;
}

struct KgCoordinatorFixture {
    explicit KgCoordinatorFixture(const std::string& prefix, std::size_t maxConnections = 2) {
        namespace fs = std::filesystem;
        dir = fs::temp_directory_path() / (prefix + std::to_string(std::random_device{}()));
        fs::create_directories(dir);
        dbPath = (dir / "kg.db").string();

        {
            yams::metadata::Database db;
            REQUIRE(db.open(dbPath, yams::metadata::ConnectionMode::Create));
            yams::metadata::MigrationManager mm(db);
            REQUIRE(mm.initialize());
            mm.registerMigrations(yams::metadata::YamsMetadataMigrations::getAllMigrations());
            REQUIRE(mm.migrate());
            db.close();
        }

        yams::metadata::ConnectionPoolConfig poolConfig;
        poolConfig.minConnections = 1;
        poolConfig.maxConnections = maxConnections;
        pool = std::make_shared<yams::metadata::ConnectionPool>(dbPath, poolConfig);
        auto kgRes = yams::metadata::makeSqliteKnowledgeGraphStore(*pool);
        REQUIRE(kgRes);
        kg = std::move(kgRes.value());
    }

    ~KgCoordinatorFixture() {
        kg.reset();
        pool->shutdown();
        pool.reset();
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
    }

    std::filesystem::path dir;
    std::string dbPath;
    std::shared_ptr<yams::metadata::ConnectionPool> pool;
    std::shared_ptr<yams::metadata::KnowledgeGraphStore> kg;
};

struct EdgeRow {
    int64_t count = 0;
    double weight = 0.0;
    std::string properties;
};

EdgeRow queryEdgesForRelation(const std::string& dbPath, const std::string& relation) {
    yams::metadata::Database db;
    REQUIRE(db.open(dbPath, yams::metadata::ConnectionMode::ReadOnly));
    auto stmt = db.prepare("SELECT COUNT(*), COALESCE(MAX(weight), 0), "
                           "COALESCE(MAX(properties), '') FROM kg_edges WHERE relation = ?");
    REQUIRE(stmt);
    REQUIRE(stmt.value().bind(1, relation));
    auto row = stmt.value().step();
    REQUIRE(row);
    REQUIRE(row.value());
    EdgeRow result;
    result.count = stmt.value().getInt64(0);
    result.weight = stmt.value().getDouble(1);
    result.properties = stmt.value().getString(2);
    db.close();
    return result;
}

yams::metadata::KGNode makeNode(const std::string& key) {
    yams::metadata::KGNode node;
    node.nodeKey = key;
    node.type = "entity";
    return node;
}

DeferredEdgeOp makeDeferredEdge(const std::string& src, const std::string& dst,
                                const std::string& relation, float weight,
                                std::optional<std::string> properties = std::nullopt) {
    DeferredEdgeOp edge;
    edge.srcNodeKey = src;
    edge.dstNodeKey = dst;
    edge.relation = relation;
    edge.weight = weight;
    edge.properties = std::move(properties);
    return edge;
}

struct CoordinatorRunner {
    explicit CoordinatorRunner(KgCoordinatorFixture& fix, WriteCoordinator::Config config,
                               std::shared_ptr<yams::metadata::MetadataRepository> meta = {})
        : coordinator(io, fix.kg, std::move(meta), config) {
        coordinator.start();
        runner = std::thread([this] { io.run(); });
    }

    ~CoordinatorRunner() { stop(); }

    void stop() {
        if (!stopped) {
            coordinator.shutdown();
            io.stop();
            if (runner.joinable()) {
                runner.join();
            }
            stopped = true;
        }
    }

    boost::asio::io_context io;
    WriteCoordinator coordinator;
    std::thread runner;
    bool stopped = false;
};

WriteCoordinator::Config kgTestConfig(bool dedup) {
    WriteCoordinator::Config config;
    config.maxBatchSize = 16;
    config.maxBatchDelayMs = std::chrono::milliseconds{1};
    config.channelCapacity = 64;
    config.kgDedupEnabled = dedup;
    return config;
}

void runDuplicateEdgeScenario(KgCoordinatorFixture& fix, bool dedup) {
    CoordinatorRunner run(fix, kgTestConfig(dedup));
    auto& coordinator = run.coordinator;

    auto nodeBatch = std::make_unique<WriteBatch>();
    nodeBatch->source = "test/kg_dedup_nodes";
    nodeBatch->ops.emplace_back(UpsertNodesOp{{makeNode("node:a"), makeNode("node:b")}});
    coordinator.enqueue(std::move(nodeBatch));

    for (int i = 0; i < 5; ++i) {
        auto edgeBatch = std::make_unique<WriteBatch>();
        edgeBatch->source = "test/kg_dedup_edges/" + std::to_string(i);
        edgeBatch->ops.emplace_back(AddDeferredEdgesOp{
            {makeDeferredEdge("node:a", "node:b", "dup_relation", 1.0f + static_cast<float>(i),
                              std::string("props-") + std::to_string(i))}});
        coordinator.enqueue(std::move(edgeBatch));
    }

    REQUIRE(coordinator.flush(std::chrono::seconds{10}).has_value());
    run.stop();
}

} // namespace

TEST_CASE("KnowledgeGraphCompletion releases only after every expected stage commits",
          "[unit][daemon][kg-completion]") {
    using yams::daemon::KnowledgeGraphCompletion;
    using yams::daemon::KnowledgeGraphCompletionStage;

    SECTION("graph then title-NL") {
        KnowledgeGraphCompletion completion(true, true);
        CHECK_FALSE(completion.markCommitted(KnowledgeGraphCompletionStage::Graph));
        CHECK(completion.markCommitted(KnowledgeGraphCompletionStage::TitleNl));
    }

    SECTION("title-NL then graph") {
        KnowledgeGraphCompletion completion(true, true);
        CHECK_FALSE(completion.markCommitted(KnowledgeGraphCompletionStage::TitleNl));
        CHECK(completion.markCommitted(KnowledgeGraphCompletionStage::Graph));
    }

    SECTION("repeating the final stage remains retry-friendly") {
        KnowledgeGraphCompletion completion(true, true);
        CHECK_FALSE(completion.markCommitted(KnowledgeGraphCompletionStage::Graph));
        REQUIRE(completion.markCommitted(KnowledgeGraphCompletionStage::TitleNl));
        CHECK(completion.markCommitted(KnowledgeGraphCompletionStage::TitleNl));
        CHECK(completion.markCommitted(KnowledgeGraphCompletionStage::Graph));
    }

    SECTION("zero expected stages and unexpected stages never release") {
        KnowledgeGraphCompletion none(false, false);
        CHECK_FALSE(none.markCommitted(KnowledgeGraphCompletionStage::Graph));
        CHECK_FALSE(none.markCommitted(KnowledgeGraphCompletionStage::TitleNl));

        KnowledgeGraphCompletion graphOnly(true, false);
        CHECK_FALSE(graphOnly.markCommitted(KnowledgeGraphCompletionStage::TitleNl));
        CHECK(graphOnly.markCommitted(KnowledgeGraphCompletionStage::Graph));

        KnowledgeGraphCompletion titleOnly(false, true);
        CHECK_FALSE(titleOnly.markCommitted(KnowledgeGraphCompletionStage::Graph));
        CHECK(titleOnly.markCommitted(KnowledgeGraphCompletionStage::TitleNl));
    }
}

TEST_CASE("PostIngestQueue: rejected KG dispatch retains durable pending intent",
          "[unit][daemon][post-ingest][kg-intent]") {
    using namespace yams::daemon;
    KgCoordinatorFixture fix("kg_overflow_intent_");
    auto meta = std::make_shared<yams::metadata::MetadataRepository>(*fix.pool);
    auto graph = std::make_shared<GraphComponent>(meta, fix.kg);
    yams::metadata::DocumentInfo doc;
    doc.filePath = "/kg/overflow.cpp";
    doc.fileName = "overflow.cpp";
    doc.sha256Hash = "kg-overflow-intent";
    auto id = meta->insertDocument(doc);
    REQUIRE(id.has_value());
    struct ResetCap {
        ~ResetCap() { TuneAdvisor::setPostIngestPendingKgMax(0); }
    } reset;
    TuneAdvisor::setPostIngestPendingKgMax(1);
    PostIngestQueue queue({}, meta, {}, fix.kg, graph, nullptr, nullptr, 8);
    queue.testing_detachKgChannel();
    PostIngestQueue::PreparedMetadataEntry prepared;
    prepared.documentId = id.value();
    prepared.hash = doc.sha256Hash;
    prepared.fileName = doc.fileName;
    prepared.filePath = doc.filePath;
    prepared.extractedText = "int overflow;";
    std::vector<PostIngestQueue::PreparedMetadataEntry> entries{prepared};
    auto dropped = InternalEventBus::instance().kgDropped();
    REQUIRE(queue.testing_commitAndDispatchKg(entries));
    REQUIRE(entries.size() == 1);
    REQUIRE_FALSE(entries.front().knowledgeGraphToken.empty());
    CHECK(InternalEventBus::instance().kgDropped() == dropped + 1);
    auto marker = meta->getMetadata(id.value(), "yams:kg_enrichment");
    REQUIRE(marker.has_value());
    REQUIRE(marker.value().has_value());
    CHECK(marker.value()->value == "pending:" + entries.front().knowledgeGraphToken);
    auto content = meta->getContent(id.value());
    REQUIRE(content.has_value());
    REQUIRE(content.value().has_value());
    CHECK(content.value()->contentText == "int overflow;");
    queue.stop();
}

TEST_CASE("PostIngestQueue: title-NL completion distinguishes GLiNER success from failure",
          "[unit][daemon][post-ingest][kg-completion]") {
    using namespace yams::daemon;
    using yams::daemon::KnowledgeGraphCompletion;
    using yams::daemon::KnowledgeGraphCompletionStage;

    KgCoordinatorFixture fix("title_nl_completion_");
    auto meta = std::make_shared<yams::metadata::MetadataRepository>(*fix.pool);
    yams::metadata::DocumentInfo doc;
    doc.filePath = "/kg/title-noop.txt";
    doc.fileName = "title-noop.txt";
    doc.sha256Hash = "title-nl-completion";
    auto id = meta->insertDocument(doc);
    REQUIRE(id.has_value());

    yams::metadata::BatchContentEntry content;
    content.documentId = id.value();
    content.contentText = "title completion content";
    content.knowledgeGraphToken = "title-shared-attempt";
    REQUIRE(meta->batchInsertContentAndIndex({content}).has_value());

    CoordinatorRunner run(fix, kgTestConfig(false), meta);
    PostIngestQueue queue(nullptr, meta, {}, fix.kg, nullptr, nullptr, nullptr, 8);
    queue.setWriteCoordinator(&run.coordinator);
    auto completion = std::make_shared<KnowledgeGraphCompletion>(true, true);
    REQUIRE_FALSE(completion->markCommitted(KnowledgeGraphCompletionStage::Graph));
    InternalEventBus::TitleExtractionJob job;
    job.hash = doc.sha256Hash;
    job.documentId = id.value();
    job.textSnippet = content.contentText;
    job.fallbackTitle = doc.fileName;
    job.filePath = doc.filePath;
    job.mimeType = "text/plain";
    job.knowledgeGraphToken = content.knowledgeGraphToken;
    job.knowledgeGraphCompletion = completion;
    auto process = [&] {
        std::vector<InternalEventBus::TitleExtractionJob> jobs;
        jobs.push_back(job);
        queue.testing_processTitleExtractionBatch(std::move(jobs));
    };
    auto marker = [&] {
        auto value = meta->getMetadata(id.value(), "yams:kg_enrichment");
        REQUIRE(value.has_value());
        REQUIRE(value.value().has_value());
        return value.value()->value;
    };

    SECTION("successful GLiNER result with no useful graph acknowledges a no-op") {
        queue.setTitleExtractor(
            [](const std::string&,
               const std::vector<std::string>&) -> yams::Result<yams::search::QueryConceptResult> {
                yams::search::QueryConceptResult result;
                result.usedGliner = true;
                return result;
            });
        process();
        REQUIRE(run.coordinator.flush(std::chrono::seconds{5}).has_value());
        CHECK(marker() == "complete:" + content.knowledgeGraphToken);
    }

    SECTION("extraction error remains pending and does not mark title-NL") {
        queue.setTitleExtractor(
            [](const std::string&,
               const std::vector<std::string>&) -> yams::Result<yams::search::QueryConceptResult> {
                return yams::Error{yams::ErrorCode::InternalError, "injected GLiNER failure"};
            });
        process();
        CHECK(marker() == "pending:" + content.knowledgeGraphToken);
        CHECK_FALSE(completion->markCommitted(KnowledgeGraphCompletionStage::Graph));
    }

    SECTION("fallback extraction remains pending and does not mark title-NL") {
        queue.setTitleExtractor(
            [](const std::string&,
               const std::vector<std::string>&) -> yams::Result<yams::search::QueryConceptResult> {
                return yams::search::QueryConceptResult{};
            });
        process();
        CHECK(marker() == "pending:" + content.knowledgeGraphToken);
        CHECK_FALSE(completion->markCommitted(KnowledgeGraphCompletionStage::Graph));
    }
    queue.stop();
}

TEST_CASE("PostIngestQueue: writer propagates failed title-NL no-op acknowledgement",
          "[unit][daemon][post-ingest][kg-completion][writer]") {
    using namespace yams::daemon;
    using yams::daemon::KnowledgeGraphCompletion;
    using yams::daemon::KnowledgeGraphCompletionStage;

    KgCoordinatorFixture fix("title_nl_writer_ack_");
    auto meta = std::make_shared<yams::metadata::MetadataRepository>(*fix.pool);
    yams::metadata::DocumentInfo doc;
    doc.filePath = "/kg/title-writer-noop.txt";
    doc.fileName = "title-writer-noop.txt";
    doc.sha256Hash = "title-nl-writer-completion";
    auto id = meta->insertDocument(doc);
    REQUIRE(id.has_value());

    yams::metadata::BatchContentEntry content;
    content.documentId = id.value();
    content.contentText = "writer-backed title completion content";
    content.knowledgeGraphToken = "title-writer-attempt";
    REQUIRE(meta->batchInsertContentAndIndex({content}).has_value());

    CoordinatorRunner run(fix, kgTestConfig(false), meta);
    PostIngestQueue queue(nullptr, meta, {}, fix.kg, nullptr, nullptr, nullptr, 8);
    queue.setWriteCoordinator(&run.coordinator);
    queue.setTitleExtractor(
        [](const std::string&,
           const std::vector<std::string>&) -> yams::Result<yams::search::QueryConceptResult> {
            yams::search::QueryConceptResult result;
            result.usedGliner = true;
            return result;
        });

    auto completion = std::make_shared<KnowledgeGraphCompletion>(true, true);
    REQUIRE_FALSE(completion->markCommitted(KnowledgeGraphCompletionStage::Graph));
    InternalEventBus::TitleExtractionJob job;
    job.hash = doc.sha256Hash;
    job.documentId = id.value();
    job.textSnippet = content.contentText;
    job.fallbackTitle = doc.fileName;
    job.filePath = doc.filePath;
    job.mimeType = "text/plain";
    job.knowledgeGraphToken = content.knowledgeGraphToken;
    job.knowledgeGraphCompletion = completion;
    auto process = [&] {
        std::vector<InternalEventBus::TitleExtractionJob> jobs;
        jobs.push_back(job);
        queue.testing_processTitleExtractionBatch(std::move(jobs));
    };
    auto marker = [&] {
        auto value = meta->getMetadata(id.value(), "yams:kg_enrichment");
        REQUIRE(value.has_value());
        REQUIRE(value.value().has_value());
        return value.value()->value;
    };

    const auto triggerSql =
        "CREATE TRIGGER reject_title_nl_ack BEFORE UPDATE OF value ON metadata "
        "WHEN OLD.document_id = " +
        std::to_string(id.value()) +
        " AND OLD.key = 'yams:kg_enrichment' "
        "AND NEW.value = 'complete:" +
        content.knowledgeGraphToken +
        "' BEGIN SELECT RAISE(ABORT, 'injected title-NL acknowledgement failure'); END";
    REQUIRE(
        fix.pool
            ->withConnection([&](yams::metadata::Database& db) { return db.execute(triggerSql); })
            .has_value());

    process();
    auto rejected = run.coordinator.flush(std::chrono::seconds{5});
    REQUIRE_FALSE(rejected.has_value());
    CHECK(rejected.error().message.find("injected title-NL acknowledgement failure") !=
          std::string::npos);
    CHECK(marker() == "pending:" + content.knowledgeGraphToken);

    REQUIRE(fix.pool
                ->withConnection([](yams::metadata::Database& db) {
                    return db.execute("DROP TRIGGER reject_title_nl_ack");
                })
                .has_value());
    process();
    REQUIRE(run.coordinator.flush(std::chrono::seconds{5}).has_value());
    CHECK(marker() == "complete:" + content.knowledgeGraphToken);
    queue.stop();
}

TEST_CASE("WriteCoordinator: KG intent acknowledges durable writes only",
          "[unit][daemon][write-coordinator][kg-intent]") {
    KgCoordinatorFixture fix("kg_intent_commit_", 1);
    auto meta = std::make_shared<yams::metadata::MetadataRepository>(*fix.pool);
    yams::metadata::DocumentInfo doc;
    doc.filePath = "/kg/intent.cpp";
    doc.fileName = "intent.cpp";
    doc.sha256Hash = "kg-intent-write";
    auto id = meta->insertDocument(doc);
    REQUIRE(id.has_value());
    yams::metadata::BatchContentEntry entry;
    entry.documentId = id.value();
    entry.contentText = "int intent;";
    entry.knowledgeGraphToken = "attempt-one";
    REQUIRE(meta->batchInsertContentAndIndex({entry}).has_value());
    CoordinatorRunner run(fix, kgTestConfig(false), meta);
    auto enqueue = [&](const std::string& token, bool expectSuccess = true) {
        auto batch = std::make_unique<WriteBatch>();
        batch->source = "test/kg-intent";
        batch->knowledgeGraphDocumentId = id.value();
        batch->knowledgeGraphToken = token;
        batch->ops.emplace_back(UpsertNodesOp{{makeNode("kg-intent-node")}});
        run.coordinator.enqueue(std::move(batch));
        auto flushed = run.coordinator.flush(std::chrono::seconds{5});
        if (expectSuccess) {
            REQUIRE(flushed.has_value());
        } else {
            REQUIRE_FALSE(flushed.has_value());
            CHECK(flushed.error().message.find("injected KG write failure") != std::string::npos);
        }
    };
    auto marker = [&] {
        auto value = meta->getMetadata(id.value(), "yams:kg_enrichment");
        REQUIRE(value.has_value());
        REQUIRE(value.value().has_value());
        return value.value()->value;
    };
    SECTION("successful commit releases the KG lease before acknowledgement") {
        enqueue("attempt-one");
        CHECK(marker() == "complete:attempt-one");
    }
    SECTION("failed KG write remains pending and can retry") {
        REQUIRE(fix.pool
                    ->withConnection([](yams::metadata::Database& db) {
                        return db.execute(
                            "CREATE TRIGGER reject_intent_node BEFORE INSERT ON kg_nodes "
                            "BEGIN SELECT RAISE(ABORT, 'injected KG write failure'); END");
                    })
                    .has_value());
        enqueue("attempt-one", false);
        CHECK(marker() == "pending:attempt-one");
        REQUIRE(fix.pool
                    ->withConnection([](yams::metadata::Database& db) {
                        return db.execute("DROP TRIGGER reject_intent_node");
                    })
                    .has_value());
        enqueue("attempt-one");
        CHECK(marker() == "complete:attempt-one");
    }
    SECTION("stale write cannot acknowledge a newer admission") {
        entry.knowledgeGraphToken = "attempt-two";
        REQUIRE(meta->batchInsertContentAndIndex({entry}).has_value());
        enqueue("attempt-one");
        CHECK(marker() == "pending:attempt-two");
        enqueue("attempt-two");
        CHECK(marker() == "complete:attempt-two");
    }
}

TEST_CASE("WriteCoordinator: shared KG completion waits for both durable stages",
          "[unit][daemon][write-coordinator][kg-completion]") {
    using yams::daemon::KnowledgeGraphCompletion;
    using yams::daemon::KnowledgeGraphCompletionStage;

    KgCoordinatorFixture fix("kg_shared_completion_", 1);
    auto meta = std::make_shared<yams::metadata::MetadataRepository>(*fix.pool);
    yams::metadata::DocumentInfo doc;
    doc.filePath = "/kg/shared-completion.cpp";
    doc.fileName = "shared-completion.cpp";
    doc.sha256Hash = "kg-shared-completion";
    auto id = meta->insertDocument(doc);
    REQUIRE(id.has_value());

    yams::metadata::BatchContentEntry entry;
    entry.documentId = id.value();
    entry.contentText = "int shared_completion;";
    entry.knowledgeGraphToken = "shared-attempt";
    REQUIRE(meta->batchInsertContentAndIndex({entry}).has_value());

    CoordinatorRunner run(fix, kgTestConfig(false), meta);
    auto completion = std::make_shared<KnowledgeGraphCompletion>(true, true);
    auto marker = [&] {
        auto value = meta->getMetadata(id.value(), "yams:kg_enrichment");
        REQUIRE(value.has_value());
        REQUIRE(value.value().has_value());
        return value.value()->value;
    };
    auto writeStage = [&](KnowledgeGraphCompletionStage stage, const std::string& nodeKey,
                          bool expectSuccess = true) {
        auto batch = std::make_unique<WriteBatch>();
        batch->source = "test/kg-shared-completion";
        batch->knowledgeGraphDocumentId = id.value();
        batch->knowledgeGraphToken = entry.knowledgeGraphToken;
        batch->knowledgeGraphCompletionStage = stage;
        batch->knowledgeGraphCompletion = completion;
        batch->ops.emplace_back(UpsertNodesOp{{makeNode(nodeKey)}});
        run.coordinator.enqueue(std::move(batch));
        auto flushed = run.coordinator.flush(std::chrono::seconds{5});
        if (expectSuccess) {
            REQUIRE(flushed.has_value());
        } else {
            REQUIRE_FALSE(flushed.has_value());
            CHECK(flushed.error().message.find("injected KG write failure") != std::string::npos);
        }
    };

    SECTION("graph then title-NL") {
        writeStage(KnowledgeGraphCompletionStage::Graph, "shared:graph-first");
        CHECK(marker() == "pending:" + entry.knowledgeGraphToken);
        writeStage(KnowledgeGraphCompletionStage::TitleNl, "shared:title-second");
        CHECK(marker() == "complete:" + entry.knowledgeGraphToken);
    }

    SECTION("title-NL then graph") {
        writeStage(KnowledgeGraphCompletionStage::TitleNl, "shared:title-first");
        CHECK(marker() == "pending:" + entry.knowledgeGraphToken);
        writeStage(KnowledgeGraphCompletionStage::Graph, "shared:graph-second");
        CHECK(marker() == "complete:" + entry.knowledgeGraphToken);
    }

    SECTION("failed KG transaction does not mark its stage") {
        REQUIRE(fix.pool
                    ->withConnection([](yams::metadata::Database& db) {
                        return db.execute(
                            "CREATE TRIGGER reject_shared_completion BEFORE INSERT ON kg_nodes "
                            "BEGIN SELECT RAISE(ABORT, 'injected KG write failure'); END");
                    })
                    .has_value());
        writeStage(KnowledgeGraphCompletionStage::Graph, "shared:rejected", false);
        CHECK(marker() == "pending:" + entry.knowledgeGraphToken);
        REQUIRE(fix.pool
                    ->withConnection([](yams::metadata::Database& db) {
                        return db.execute("DROP TRIGGER reject_shared_completion");
                    })
                    .has_value());

        CHECK_FALSE(completion->markCommitted(KnowledgeGraphCompletionStage::TitleNl));
        writeStage(KnowledgeGraphCompletionStage::Graph, "shared:retry");
        CHECK(marker() == "complete:" + entry.knowledgeGraphToken);
    }
}

TEST_CASE("WriteCoordinator: tryEnqueue rejects batches at channel capacity",
          "[unit][daemon][write-coordinator]") {
    boost::asio::io_context io;
    WriteCoordinator::Config config;
    config.maxBatchSize = 8;
    config.maxBatchDelayMs = std::chrono::milliseconds{1};
    config.channelCapacity = 2;
    WriteCoordinator coordinator(io, {}, {}, config);

    coordinator.enqueue(makeTermBatch("alpha"));
    coordinator.enqueue(makeTermBatch("beta"));
    REQUIRE((coordinator.queuedBatches() == 2));

    auto rejected = makeTermBatch("gamma");
    CHECK_FALSE(coordinator.tryEnqueue(rejected));
    REQUIRE((rejected != nullptr));
    CHECK((coordinator.queuedBatches() == 2));

    coordinator.enqueue(makeTermBatch("forced"));
    REQUIRE((coordinator.queuedBatches() == 3));

    auto pressureStats = coordinator.getStats();
    CHECK((pressureStats.maxQueueDepth == 3));
    CHECK((pressureStats.capacityRejections == 1));
    CHECK((pressureStats.forcedEnqueuesOverCapacity == 1));

    coordinator.start();
    std::thread writerLoop([&io] { io.run(); });

    auto flushResult = coordinator.flush(std::chrono::seconds{10});
    REQUIRE((flushResult.has_value()));

    CHECK(coordinator.tryEnqueue(rejected));
    CHECK((rejected == nullptr));

    auto secondFlush = coordinator.flush(std::chrono::seconds{10});
    REQUIRE((secondFlush.has_value()));

    auto stats = coordinator.getStats();
    CHECK((stats.batchesEnqueued == 4));
    CHECK((stats.batchesCommitted == 4));

    coordinator.shutdown();
    io.stop();
    if (writerLoop.joinable()) {
        writerLoop.join();
    }
}

TEST_CASE("WriteCoordinator: shutdown drains queued batches and rejects new enqueue",
          "[unit][daemon][write-coordinator]") {
    boost::asio::io_context io;
    WriteCoordinator::Config config;
    config.maxBatchSize = 1;
    config.maxBatchDelayMs = std::chrono::milliseconds{1};
    config.channelCapacity = 8;
    WriteCoordinator coordinator(io, {}, {}, config);
    CHECK_FALSE(coordinator.isShuttingDown());

    coordinator.enqueue(makeTermBatch("alpha"));
    coordinator.enqueue(makeTermBatch("beta"));
    REQUIRE((coordinator.queuedBatches() == 2));

    coordinator.start();
    std::thread writerLoop([&io] { io.run(); });

    coordinator.shutdown();
    io.stop();
    if (writerLoop.joinable()) {
        writerLoop.join();
    }

    CHECK((coordinator.queuedBatches() == 0));
    CHECK(coordinator.isShuttingDown());
    auto stats = coordinator.getStats();
    CHECK((stats.batchesEnqueued == 2));
    CHECK((stats.batchesCommitted == 2));

    auto lateBatch = makeTermBatch("gamma");
    CHECK_FALSE(coordinator.tryEnqueue(lateBatch));
    CHECK((lateBatch != nullptr));
    CHECK((coordinator.queuedBatches() == 0));
}

TEST_CASE("WriteCoordinator: orphan edge/doc-entity cleanup populates deletion stats",
          "[unit][daemon][write-coordinator][kg]") {
    // Regression for #7: RepairService::cleanOrphanedKgEntries reported edges=0 /
    // doc_entities=0 because it never read the deletion counts back. The counts are
    // available via WriteCoordinator::getStats() (edgesDeleted/docEntitiesDeleted),
    // which the repair path now snapshots before/after the flush. This proves the
    // stats source is actually populated by the orphan-cleanup ops.
    namespace fs = std::filesystem;
    auto dir =
        fs::temp_directory_path() / ("wc_kg_orphan_" + std::to_string(std::random_device{}()));
    fs::create_directories(dir);
    auto dbPath = (dir / "kg.db").string();

    {
        yams::metadata::Database db;
        auto open = db.open(dbPath, yams::metadata::ConnectionMode::Create);
        REQUIRE(open);
        yams::metadata::MigrationManager mm(db);
        REQUIRE(mm.initialize());
        mm.registerMigrations(yams::metadata::YamsMetadataMigrations::getAllMigrations());
        REQUIRE(mm.migrate());
        db.close();
    }

    yams::metadata::ConnectionPoolConfig poolConfig;
    poolConfig.maxConnections = 2;
    auto pool = std::make_shared<yams::metadata::ConnectionPool>(dbPath, poolConfig);

    // Insert a genuinely orphaned edge directly. kg_edges has ON DELETE CASCADE on
    // both endpoints, so deleting a node also removes its edges — to create the
    // orphan condition the repair path is meant to clean up (an edge whose endpoint
    // node no longer exists), insert the edge with foreign keys disabled, pointing
    // at node ids that do not exist.
    {
        yams::metadata::Database db;
        auto open = db.open(dbPath, yams::metadata::ConnectionMode::ReadWrite);
        REQUIRE(open);
        REQUIRE(db.execute("PRAGMA foreign_keys = OFF"));
        REQUIRE(db.execute("INSERT INTO kg_edges (src_node_id, dst_node_id, relation) "
                           "VALUES (999001, 999002, 'related')"));
        db.close();
    }

    auto kgRes = yams::metadata::makeSqliteKnowledgeGraphStore(*pool);
    REQUIRE(kgRes);
    std::shared_ptr<yams::metadata::KnowledgeGraphStore> kg = std::move(kgRes.value());

    boost::asio::io_context io;
    WriteCoordinator::Config config;
    config.maxBatchSize = 4;
    config.maxBatchDelayMs = std::chrono::milliseconds{1};
    config.channelCapacity = 8;
    WriteCoordinator coordinator(io, kg, {}, config);

    coordinator.start();
    std::thread writerLoop([&io] { io.run(); });

    const auto before = coordinator.getStats();

    auto batch = std::make_unique<WriteBatch>();
    batch->source = "test/orphan_cleanup";
    batch->ops.emplace_back(DeleteOrphanedEdgesOp{});
    batch->ops.emplace_back(DeleteOrphanedDocEntitiesOp{});
    coordinator.enqueue(std::move(batch));

    auto flushResult = coordinator.flush(std::chrono::seconds{10});
    REQUIRE(flushResult.has_value());

    const auto after = coordinator.getStats();
    CHECK((after.edgesDeleted - before.edgesDeleted) == 1);

    coordinator.shutdown();
    io.stop();
    if (writerLoop.joinable()) {
        writerLoop.join();
    }

    kg.reset();
    pool->shutdown();
    pool.reset();
    std::error_code ec;
    fs::remove_all(dir, ec);
}

TEST_CASE("WriteCoordinator: duplicate deferred edges coalesce to one row with merged weight",
          "[unit][daemon][write-coordinator][kg][dedup]") {
    KgCoordinatorFixture fix("wc_kg_dedup_");
    runDuplicateEdgeScenario(fix, true);

    auto row = queryEdgesForRelation(fix.dbPath, "dup_relation");
    CHECK((row.count == 1));
    CHECK((row.weight == 5.0));
    CHECK((row.properties == "props-4"));
}

TEST_CASE("WriteCoordinator: dedup disabled produces identical final edge state",
          "[unit][daemon][write-coordinator][kg][dedup]") {
    KgCoordinatorFixture withDedup("wc_kg_parity_on_");
    runDuplicateEdgeScenario(withDedup, true);
    auto dedupRow = queryEdgesForRelation(withDedup.dbPath, "dup_relation");

    KgCoordinatorFixture withoutDedup("wc_kg_parity_off_");
    runDuplicateEdgeScenario(withoutDedup, false);
    auto directRow = queryEdgesForRelation(withoutDedup.dbPath, "dup_relation");

    CHECK((dedupRow.count == directRow.count));
    CHECK((dedupRow.weight == directRow.weight));
    CHECK((dedupRow.properties == directRow.properties));
}

TEST_CASE("WriteCoordinator: coalescing stats populate",
          "[unit][daemon][write-coordinator][kg][dedup]") {
    KgCoordinatorFixture fix("wc_kg_dedup_stats_");
    CoordinatorRunner run(fix, kgTestConfig(true));
    auto& coordinator = run.coordinator;

    auto nodeBatch = std::make_unique<WriteBatch>();
    nodeBatch->source = "test/kg_stats_nodes";
    nodeBatch->ops.emplace_back(UpsertNodesOp{{makeNode("stat:a"), makeNode("stat:b")}});
    coordinator.enqueue(std::move(nodeBatch));
    REQUIRE(coordinator.flush(std::chrono::seconds{10}).has_value());

    auto edgeBatch = std::make_unique<WriteBatch>();
    edgeBatch->source = "test/kg_stats_edges";
    edgeBatch->ops.emplace_back(
        AddDeferredEdgesOp{{makeDeferredEdge("stat:a", "stat:b", "stat_rel", 1.0f),
                            makeDeferredEdge("stat:a", "stat:b", "stat_rel", 2.0f),
                            makeDeferredEdge("stat:a", "stat:b", "stat_rel", 3.0f)}});
    coordinator.enqueue(std::move(edgeBatch));
    REQUIRE(coordinator.flush(std::chrono::seconds{10}).has_value());

    auto stats = coordinator.getStats();
    CHECK((stats.edgesCoalesced == 2));
    CHECK((stats.edgesAdded == 1));
    CHECK((stats.nodeKeyLookupsBatched >= 2));
    run.stop();

    auto row = queryEdgesForRelation(fix.dbPath, "stat_rel");
    CHECK((row.count == 1));
    CHECK((row.weight == 3.0));
}

TEST_CASE("WriteCoordinator: deferred edges resolve prior-flush nodes via bulk prefetch",
          "[unit][daemon][write-coordinator][kg][dedup]") {
    constexpr int kNodeCount = 1000;
    KgCoordinatorFixture fix("wc_kg_prefetch_");
    CoordinatorRunner run(fix, kgTestConfig(true));
    auto& coordinator = run.coordinator;

    std::vector<yams::metadata::KGNode> nodes;
    nodes.reserve(kNodeCount);
    for (int i = 0; i < kNodeCount; ++i) {
        nodes.push_back(makeNode("bulk:" + std::to_string(i)));
    }
    auto nodeBatch = std::make_unique<WriteBatch>();
    nodeBatch->source = "test/kg_prefetch_nodes";
    nodeBatch->ops.emplace_back(UpsertNodesOp{std::move(nodes)});
    coordinator.enqueue(std::move(nodeBatch));
    REQUIRE(coordinator.flush(std::chrono::seconds{30}).has_value());

    std::vector<DeferredEdgeOp> edges;
    edges.reserve(kNodeCount / 2);
    for (int i = 0; i + 1 < kNodeCount; i += 2) {
        edges.push_back(makeDeferredEdge("bulk:" + std::to_string(i),
                                         "bulk:" + std::to_string(i + 1), "bulk_rel", 1.0f));
    }
    auto edgeBatch = std::make_unique<WriteBatch>();
    edgeBatch->source = "test/kg_prefetch_edges";
    edgeBatch->ops.emplace_back(AddDeferredEdgesOp{std::move(edges)});
    coordinator.enqueue(std::move(edgeBatch));
    REQUIRE(coordinator.flush(std::chrono::seconds{30}).has_value());

    auto stats = coordinator.getStats();
    CHECK((stats.nodeKeyLookupsBatched >= kNodeCount));
    run.stop();

    auto row = queryEdgesForRelation(fix.dbPath, "bulk_rel");
    CHECK((row.count == kNodeCount / 2));
}

TEST_CASE("WriteCoordinator: delete op mid-stream does not lose buffered edges",
          "[unit][daemon][write-coordinator][kg][dedup]") {
    KgCoordinatorFixture fix("wc_kg_delete_order_");
    CoordinatorRunner run(fix, kgTestConfig(true));
    auto& coordinator = run.coordinator;

    auto batch = std::make_unique<WriteBatch>();
    batch->source = "test/kg_delete_order";
    batch->ops.emplace_back(UpsertNodesOp{{makeNode("del:a"), makeNode("del:b")}});
    batch->ops.emplace_back(
        AddDeferredEdgesOp{{makeDeferredEdge("del:a", "del:b", "del_rel", 1.0f)}});
    batch->ops.emplace_back(DeleteOrphanedDocEntitiesOp{});
    batch->ops.emplace_back(
        AddDeferredEdgesOp{{makeDeferredEdge("del:b", "del:a", "del_rel", 2.0f)}});
    coordinator.enqueue(std::move(batch));
    REQUIRE(coordinator.flush(std::chrono::seconds{10}).has_value());
    run.stop();

    auto row = queryEdgesForRelation(fix.dbPath, "del_rel");
    CHECK((row.count == 2));
}

TEST_CASE("WriteCoordinator: embedding acknowledgement waits for the matching commit",
          "[unit][daemon][write-coordinator][embedding][ack]") {
    using yams::daemon::EmbeddingCompletionAcknowledgement;

    KgCoordinatorFixture fix("yams_wc_embedding_ack_deferred_");
    auto repo = std::make_shared<yams::metadata::MetadataRepository>(
        *fix.pool, nullptr, yams::metadata::MetadataRepository::SchemaBootstrapMode::AssumeReady);
    const std::string hash = "wc-ack-deferred";
    yams::metadata::DocumentInfo info;
    info.filePath = "/tmp/" + hash + ".txt";
    info.fileName = hash + ".txt";
    info.fileExtension = ".txt";
    info.fileSize = 16;
    info.sha256Hash = hash;
    info.mimeType = "text/plain";
    info.createdTime = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
    info.modifiedTime = info.createdTime;
    info.indexedTime = info.createdTime;
    yams::metadata::populatePathDerivedFields(info);
    REQUIRE(repo->insertDocument(info).has_value());
    auto token = repo->beginDocumentEmbeddingDerivation(hash, "recipe");
    REQUIRE(token.has_value());

    boost::asio::io_context io;
    WriteCoordinator coordinator(io, fix.kg, repo, kgTestConfig(false));
    std::atomic<int> callbackCount{0};
    std::atomic<bool> callbackObservedReady{false};
    std::optional<yams::Result<EmbeddingCompletionAcknowledgement>> acknowledgement;
    auto batch = std::make_unique<WriteBatch>();
    batch->source = "test/embedding_ack_deferred";
    CompleteDocumentEmbeddingsByHashesOp op;
    op.modelName = "model-x";
    op.derivations = {token.value()};
    op.acknowledgement = [&](yams::Result<EmbeddingCompletionAcknowledgement> result) {
        acknowledgement.emplace(std::move(result));
        auto ready = repo->hasDocumentEmbeddingByHash(hash);
        callbackObservedReady.store(ready.has_value() && ready.value(), std::memory_order_release);
        callbackCount.fetch_add(1, std::memory_order_release);
    };
    batch->ops.emplace_back(std::move(op));
    coordinator.enqueue(std::move(batch));

    CHECK(callbackCount.load(std::memory_order_acquire) == 0);
    coordinator.start();
    std::thread writerLoop([&io] { io.run(); });
    coordinator.shutdown();
    REQUIRE(callbackCount.load(std::memory_order_acquire) == 1);
    REQUIRE(acknowledgement.has_value());
    REQUIRE(acknowledgement->has_value());
    CHECK(acknowledgement->value().requested == 1);
    CHECK(acknowledgement->value().completed == 1);
    CHECK(callbackObservedReady.load(std::memory_order_acquire));

    io.stop();
    writerLoop.join();
    repo.reset();
}

TEST_CASE("WriteCoordinator: embedding acknowledgements isolate results after metadata starts",
          "[unit][daemon][write-coordinator][embedding][ack]") {
    using yams::daemon::EmbeddingCompletionAcknowledgement;

    KgCoordinatorFixture fix("yams_wc_embedding_ack_isolated_");
    auto repo = std::make_shared<yams::metadata::MetadataRepository>(
        *fix.pool, nullptr, yams::metadata::MetadataRepository::SchemaBootstrapMode::AssumeReady);
    std::vector<yams::metadata::EmbeddingDerivationToken> tokens;
    for (const auto& hash : {std::string{"wc-ack-failed"}, std::string{"wc-ack-success"}}) {
        yams::metadata::DocumentInfo info;
        info.filePath = "/tmp/" + hash + ".txt";
        info.fileName = hash + ".txt";
        info.fileExtension = ".txt";
        info.fileSize = 16;
        info.sha256Hash = hash;
        info.mimeType = "text/plain";
        info.createdTime =
            std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
        info.modifiedTime = info.createdTime;
        info.indexedTime = info.createdTime;
        yams::metadata::populatePathDerivedFields(info);
        REQUIRE(repo->insertDocument(info).has_value());
        auto token = repo->beginDocumentEmbeddingDerivation(hash, "recipe");
        REQUIRE(token.has_value());
        tokens.push_back(std::move(token.value()));
    }

    boost::asio::io_context io;
    WriteCoordinator coordinator(io, fix.kg, repo, kgTestConfig(false));
    std::optional<yams::Result<EmbeddingCompletionAcknowledgement>> failedAck;
    std::optional<yams::Result<EmbeddingCompletionAcknowledgement>> successfulAck;
    std::atomic<int> failedCalls{0};
    std::atomic<int> successfulCalls{0};
    auto batch = std::make_unique<WriteBatch>();
    batch->source = "test/embedding_ack_isolated";
    CompleteDocumentEmbeddingsByHashesOp failed;
    failed.derivations = {tokens[0]};
    failed.acknowledgement = [&](yams::Result<EmbeddingCompletionAcknowledgement> result) {
        failedAck.emplace(std::move(result));
        failedCalls.fetch_add(1, std::memory_order_release);
    };
    batch->ops.emplace_back(std::move(failed));
    CompleteDocumentEmbeddingsByHashesOp successful;
    successful.modelName = "model-x";
    successful.derivations = {tokens[1]};
    successful.acknowledgement = [&](yams::Result<EmbeddingCompletionAcknowledgement> result) {
        successfulAck.emplace(std::move(result));
        successfulCalls.fetch_add(1, std::memory_order_release);
    };
    batch->ops.emplace_back(std::move(successful));

    coordinator.enqueue(std::move(batch));
    coordinator.start();
    std::thread writerLoop([&io] { io.run(); });
    auto flushed = coordinator.flush(std::chrono::seconds{10});
    REQUIRE_FALSE(flushed.has_value());
    REQUIRE(failedCalls.load(std::memory_order_acquire) == 1);
    REQUIRE(successfulCalls.load(std::memory_order_acquire) == 1);
    REQUIRE(failedAck.has_value());
    CHECK_FALSE(failedAck->has_value());
    CHECK(failedAck->error().code == yams::ErrorCode::InvalidArgument);
    REQUIRE(successfulAck.has_value());
    REQUIRE(successfulAck->has_value());
    CHECK(successfulAck->value().completed == 1);
    auto ready = repo->hasDocumentEmbeddingByHash(tokens[1].hash);
    REQUIRE(ready.has_value());
    CHECK(ready.value());

    coordinator.shutdown();
    io.stop();
    writerLoop.join();
    repo.reset();
}

TEST_CASE("WriteCoordinator: retryable capacity rejection preserves embedding acknowledgement",
          "[unit][daemon][write-coordinator][embedding][ack]") {
    using yams::daemon::EmbeddingCompletionAcknowledgement;

    boost::asio::io_context io;
    WriteCoordinator::Config config;
    config.maxBatchSize = 1;
    config.maxBatchDelayMs = std::chrono::milliseconds{1};
    config.channelCapacity = 1;
    WriteCoordinator coordinator(io, {}, {}, config);
    coordinator.enqueue(makeTermBatch("occupy-capacity"));

    std::atomic<int> rejectedCalls{0};
    std::optional<yams::Result<EmbeddingCompletionAcknowledgement>> rejectedAck;
    auto rejected = std::make_unique<WriteBatch>();
    rejected->source = "test/embedding_ack_rejected";
    CompleteDocumentEmbeddingsByHashesOp rejectedOp;
    rejectedOp.modelName = "model-x";
    rejectedOp.derivations = {{"hash", "generation", "recipe"}};
    rejectedOp.acknowledgement = [&](yams::Result<EmbeddingCompletionAcknowledgement> result) {
        rejectedAck.emplace(std::move(result));
        rejectedCalls.fetch_add(1, std::memory_order_release);
    };
    rejected->ops.emplace_back(std::move(rejectedOp));
    CHECK_FALSE(coordinator.tryEnqueue(rejected));
    CHECK(rejected != nullptr);
    CHECK(rejectedCalls.load(std::memory_order_acquire) == 0);
    CHECK_FALSE(rejectedAck.has_value());

    auto capacityFuture = boost::asio::co_spawn(
        io,
        coordinator.asyncCompleteEmbeddingDerivations({{"async-hash", "generation", "recipe"}},
                                                      "model-x", "test/embedding_awaiter_capacity"),
        boost::asio::use_future);
    io.run();
    auto capacityResult = capacityFuture.get();
    REQUIRE_FALSE(capacityResult.has_value());
    CHECK(capacityResult.error().code == yams::ErrorCode::ResourceExhausted);

    io.restart();
    coordinator.start();
    std::thread writerLoop([&io] { io.run(); });
    REQUIRE(coordinator.flush(std::chrono::seconds{10}).has_value());
    CHECK(coordinator.tryEnqueue(rejected));
    CHECK(rejected == nullptr);
    REQUIRE(coordinator.flush(std::chrono::seconds{10}).has_value());
    REQUIRE(rejectedCalls.load(std::memory_order_acquire) == 1);
    REQUIRE(rejectedAck.has_value());
    REQUIRE_FALSE(rejectedAck->has_value());
    CHECK(rejectedAck->error().code == yams::ErrorCode::InvalidState);

    coordinator.shutdown();
    writerLoop.join();
    CHECK(rejectedCalls.load(std::memory_order_acquire) == 1);
}

TEST_CASE("WriteCoordinator: shutdown admissions settle embedding acknowledgements once",
          "[unit][daemon][write-coordinator][embedding][ack]") {
    using yams::daemon::EmbeddingCompletionAcknowledgement;

    boost::asio::io_context io;
    WriteCoordinator coordinator(io, {}, {}, {});
    coordinator.start();
    std::thread writerLoop([&io] { io.run(); });
    coordinator.shutdown();
    writerLoop.join();

    std::atomic<int> shutdownCalls{0};
    std::optional<yams::Result<EmbeddingCompletionAcknowledgement>> shutdownAck;
    auto afterShutdown = std::make_unique<WriteBatch>();
    afterShutdown->source = "test/embedding_ack_shutdown";
    CompleteDocumentEmbeddingsByHashesOp shutdownOp;
    shutdownOp.modelName = "model-x";
    shutdownOp.derivations = {{"hash", "generation", "recipe"}};
    shutdownOp.acknowledgement = [&](yams::Result<EmbeddingCompletionAcknowledgement> result) {
        shutdownAck.emplace(std::move(result));
        shutdownCalls.fetch_add(1, std::memory_order_release);
    };
    afterShutdown->ops.emplace_back(std::move(shutdownOp));
    coordinator.enqueue(std::move(afterShutdown));
    REQUIRE(shutdownCalls.load(std::memory_order_acquire) == 1);
    REQUIRE(shutdownAck.has_value());
    REQUIRE_FALSE(shutdownAck->has_value());
    CHECK(shutdownAck->error().code == yams::ErrorCode::SystemShutdown);

    io.restart();
    auto shutdownFuture = boost::asio::co_spawn(
        io,
        coordinator.asyncCompleteEmbeddingDerivations({{"hash", "generation", "recipe"}}, "model-x",
                                                      "test/embedding_awaiter_shutdown"),
        boost::asio::use_future);
    io.run();
    auto shutdownResult = shutdownFuture.get();
    REQUIRE_FALSE(shutdownResult.has_value());
    CHECK(shutdownResult.error().code == yams::ErrorCode::SystemShutdown);
}

TEST_CASE("WriteCoordinator: shutdown timeout releases pending and in-flight embedding awaiters",
          "[unit][daemon][write-coordinator][embedding][ack][shutdown]") {
    using yams::daemon::EmbeddingCompletionAcknowledgement;

    KgCoordinatorFixture fix("yams_wc_embedding_ack_shutdown_timeout_");
    auto repo = std::make_shared<yams::metadata::MetadataRepository>(
        *fix.pool, nullptr, yams::metadata::MetadataRepository::SchemaBootstrapMode::AssumeReady);
    std::vector<yams::metadata::EmbeddingDerivationToken> tokens;
    for (const auto& hash :
         {std::string{"wc-ack-shutdown-blocker"}, std::string{"wc-ack-shutdown-inflight"},
          std::string{"wc-ack-shutdown-pending"}}) {
        yams::metadata::DocumentInfo info;
        info.filePath = "/tmp/" + hash + ".txt";
        info.fileName = hash + ".txt";
        info.fileExtension = ".txt";
        info.fileSize = 16;
        info.sha256Hash = hash;
        info.mimeType = "text/plain";
        info.createdTime =
            std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
        info.modifiedTime = info.createdTime;
        info.indexedTime = info.createdTime;
        yams::metadata::populatePathDerivedFields(info);
        REQUIRE(repo->insertDocument(info).has_value());
        auto token = repo->beginDocumentEmbeddingDerivation(hash, "recipe");
        REQUIRE(token.has_value());
        tokens.push_back(std::move(token.value()));
    }

    boost::asio::io_context io;
    WriteCoordinator::Config config = kgTestConfig(false);
    config.maxBatchSize = 1;
    config.shutdownTimeout = std::chrono::milliseconds{25};
    WriteCoordinator coordinator(io, fix.kg, repo, config);

    std::promise<void> blockerEntered;
    auto blockerEnteredFuture = blockerEntered.get_future();
    std::promise<void> releaseBlocker;
    auto releaseBlockerFuture = releaseBlocker.get_future().share();
    std::atomic<int> blockerCalls{0};
    std::atomic<int> inFlightCalls{0};
    std::optional<yams::Result<EmbeddingCompletionAcknowledgement>> blockerAck;
    std::optional<yams::Result<EmbeddingCompletionAcknowledgement>> inFlightAck;

    auto blockingBatch = std::make_unique<WriteBatch>();
    blockingBatch->source = "test/embedding_ack_shutdown_blocked_writer";
    CompleteDocumentEmbeddingsByHashesOp blocker;
    blocker.modelName = "model-x";
    blocker.derivations = {tokens[0]};
    blocker.acknowledgement = [&](yams::Result<EmbeddingCompletionAcknowledgement> result) {
        blockerAck.emplace(std::move(result));
        blockerCalls.fetch_add(1, std::memory_order_release);
        blockerEntered.set_value();
        releaseBlockerFuture.wait();
    };
    blockingBatch->ops.emplace_back(std::move(blocker));
    CompleteDocumentEmbeddingsByHashesOp inFlight;
    inFlight.modelName = "model-x";
    inFlight.derivations = {tokens[1]};
    inFlight.acknowledgement = [&](yams::Result<EmbeddingCompletionAcknowledgement> result) {
        inFlightAck.emplace(std::move(result));
        inFlightCalls.fetch_add(1, std::memory_order_release);
    };
    blockingBatch->ops.emplace_back(std::move(inFlight));
    coordinator.enqueue(std::move(blockingBatch));

    auto pendingFuture =
        boost::asio::co_spawn(io,
                              coordinator.asyncCompleteEmbeddingDerivations(
                                  {tokens[2]}, "model-x", "test/embedding_ack_shutdown_pending"),
                              boost::asio::use_future);
    io.poll();
    REQUIRE(coordinator.queuedBatches() == 2);

    io.restart();
    coordinator.start();
    std::thread writerOne([&io] { io.run(); });
    std::thread writerTwo([&io] { io.run(); });
    REQUIRE(blockerEnteredFuture.wait_for(std::chrono::seconds{5}) == std::future_status::ready);

    const auto shutdownStart = std::chrono::steady_clock::now();
    coordinator.shutdown();
    const auto shutdownElapsed = std::chrono::steady_clock::now() - shutdownStart;
    CHECK(shutdownElapsed < std::chrono::seconds{1});

    REQUIRE(inFlightCalls.load(std::memory_order_acquire) == 1);
    REQUIRE(inFlightAck.has_value());
    REQUIRE_FALSE(inFlightAck->has_value());
    CHECK(inFlightAck->error().code == yams::ErrorCode::SystemShutdown);
    REQUIRE(pendingFuture.wait_for(std::chrono::seconds{1}) == std::future_status::ready);
    auto pendingAck = pendingFuture.get();
    REQUIRE_FALSE(pendingAck.has_value());
    CHECK(pendingAck.error().code == yams::ErrorCode::SystemShutdown);

    releaseBlocker.set_value();
    writerOne.join();
    writerTwo.join();
    REQUIRE(blockerCalls.load(std::memory_order_acquire) == 1);
    REQUIRE(blockerAck.has_value());
    REQUIRE(blockerAck->has_value());
    CHECK(inFlightCalls.load(std::memory_order_acquire) == 1);

    // Shutdown cancellation bounds the acknowledgement wait; it does not retract admitted writes.
    for (const auto& token : tokens) {
        auto ready = repo->hasDocumentEmbeddingByHash(token.hash);
        REQUIRE(ready.has_value());
        CHECK(ready.value());
    }
    repo.reset();
}

TEST_CASE("WriteCoordinator: cancelling an embedding awaiter does not leave a dangling handler",
          "[unit][daemon][write-coordinator][embedding][ack]") {
    KgCoordinatorFixture fix("yams_wc_embedding_ack_cancel_");
    auto repo = std::make_shared<yams::metadata::MetadataRepository>(
        *fix.pool, nullptr, yams::metadata::MetadataRepository::SchemaBootstrapMode::AssumeReady);
    const std::string hash = "wc-ack-cancel";
    yams::metadata::DocumentInfo info;
    info.filePath = "/tmp/" + hash + ".txt";
    info.fileName = hash + ".txt";
    info.fileExtension = ".txt";
    info.fileSize = 16;
    info.sha256Hash = hash;
    info.mimeType = "text/plain";
    info.createdTime = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
    info.modifiedTime = info.createdTime;
    info.indexedTime = info.createdTime;
    yams::metadata::populatePathDerivedFields(info);
    REQUIRE(repo->insertDocument(info).has_value());
    auto token = repo->beginDocumentEmbeddingDerivation(hash, "recipe");
    REQUIRE(token.has_value());

    boost::asio::io_context io;
    WriteCoordinator coordinator(io, fix.kg, repo, kgTestConfig(false));
    boost::asio::cancellation_signal cancellation;
    auto future = boost::asio::co_spawn(
        io,
        coordinator.asyncCompleteEmbeddingDerivations({token.value()}, "model-x",
                                                      "test/embedding_ack_cancel"),
        boost::asio::bind_cancellation_slot(cancellation.slot(), boost::asio::use_future));
    io.poll();
    REQUIRE(coordinator.queuedBatches() == 1);
    cancellation.emit(boost::asio::cancellation_type::all);
    io.restart();
    io.run_for(std::chrono::milliseconds{100});
    REQUIRE(future.wait_for(std::chrono::milliseconds{0}) == std::future_status::ready);
    auto cancelled = future.get();
    REQUIRE_FALSE(cancelled.has_value());
    CHECK(cancelled.error().code == yams::ErrorCode::OperationCancelled);

    coordinator.start();
    io.restart();
    std::thread writerLoop([&io] { io.run(); });
    REQUIRE(coordinator.flush(std::chrono::seconds{10}).has_value());
    auto ready = repo->hasDocumentEmbeddingByHash(hash);
    REQUIRE(ready.has_value());
    CHECK(ready.value());
    coordinator.shutdown();
    io.stop();
    writerLoop.join();
    repo.reset();
}

TEST_CASE("WriteCoordinator: stale embedding awaitable reports zero committed tokens",
          "[unit][daemon][write-coordinator][embedding][ack]") {
    KgCoordinatorFixture fix("yams_wc_embedding_ack_stale_");
    auto repo = std::make_shared<yams::metadata::MetadataRepository>(
        *fix.pool, nullptr, yams::metadata::MetadataRepository::SchemaBootstrapMode::AssumeReady);
    const std::string hash = "wc-ack-stale";
    yams::metadata::DocumentInfo info;
    info.filePath = "/tmp/" + hash + ".txt";
    info.fileName = hash + ".txt";
    info.fileExtension = ".txt";
    info.fileSize = 16;
    info.sha256Hash = hash;
    info.mimeType = "text/plain";
    info.createdTime = std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
    info.modifiedTime = info.createdTime;
    info.indexedTime = info.createdTime;
    yams::metadata::populatePathDerivedFields(info);
    REQUIRE(repo->insertDocument(info).has_value());
    auto stale = repo->beginDocumentEmbeddingDerivation(hash, "recipe");
    REQUIRE(stale.has_value());
    auto current = repo->beginDocumentEmbeddingDerivation(hash, "recipe");
    REQUIRE(current.has_value());

    boost::asio::io_context io;
    WriteCoordinator coordinator(io, fix.kg, repo, kgTestConfig(false));
    coordinator.start();
    std::thread writerLoop([&io] { io.run(); });

    auto staleFuture =
        boost::asio::co_spawn(io,
                              coordinator.asyncCompleteEmbeddingDerivations(
                                  {stale.value()}, "model-x", "test/embedding_ack_stale"),
                              boost::asio::use_future);
    auto staleAck = staleFuture.get();
    REQUIRE(staleAck.has_value());
    CHECK(staleAck.value().requested == 1);
    CHECK(staleAck.value().completed == 0);
    auto notReady = repo->hasDocumentEmbeddingByHash(hash);
    REQUIRE(notReady.has_value());
    CHECK_FALSE(notReady.value());

    auto currentFuture =
        boost::asio::co_spawn(io,
                              coordinator.asyncCompleteEmbeddingDerivations(
                                  {current.value()}, "model-x", "test/embedding_ack_current"),
                              boost::asio::use_future);
    auto currentAck = currentFuture.get();
    REQUIRE(currentAck.has_value());
    CHECK(currentAck.value().requested == 1);
    CHECK(currentAck.value().completed == 1);
    auto ready = repo->hasDocumentEmbeddingByHash(hash);
    REQUIRE(ready.has_value());
    CHECK(ready.value());

    coordinator.shutdown();
    io.stop();
    writerLoop.join();
    repo.reset();
}

TEST_CASE("WriteCoordinator: mixed embedding acknowledgement reports committed token count",
          "[unit][daemon][write-coordinator][embedding][ack]") {
    KgCoordinatorFixture fix("yams_wc_embedding_ack_mixed_");
    auto repo = std::make_shared<yams::metadata::MetadataRepository>(
        *fix.pool, nullptr, yams::metadata::MetadataRepository::SchemaBootstrapMode::AssumeReady);

    auto beginDerivation = [&](const std::string& hash) {
        yams::metadata::DocumentInfo info;
        info.filePath = "/tmp/" + hash + ".txt";
        info.fileName = hash + ".txt";
        info.fileExtension = ".txt";
        info.fileSize = 16;
        info.sha256Hash = hash;
        info.mimeType = "text/plain";
        info.createdTime =
            std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
        info.modifiedTime = info.createdTime;
        info.indexedTime = info.createdTime;
        yams::metadata::populatePathDerivedFields(info);
        REQUIRE(repo->insertDocument(info).has_value());
        auto token = repo->beginDocumentEmbeddingDerivation(hash, "recipe");
        REQUIRE(token.has_value());
        return token.value();
    };

    const std::string committedHash = "wc-ack-mixed-committed";
    const std::string staleHash = "wc-ack-mixed-stale";
    auto committedToken = beginDerivation(committedHash);
    auto staleToken = beginDerivation(staleHash);
    REQUIRE(repo->beginDocumentEmbeddingDerivation(staleHash, "recipe").has_value());

    boost::asio::io_context io;
    WriteCoordinator coordinator(io, fix.kg, repo, kgTestConfig(false));
    coordinator.start();
    std::thread writerLoop([&io] { io.run(); });

    auto mixedFuture = boost::asio::co_spawn(
        io,
        coordinator.asyncCompleteEmbeddingDerivations({committedToken, staleToken}, "model-x",
                                                      "test/embedding_ack_mixed"),
        boost::asio::use_future);
    auto mixedAck = mixedFuture.get();
    REQUIRE(mixedAck.has_value());
    CHECK(mixedAck.value().requested == 2);
    CHECK(mixedAck.value().completed == 1);

    auto committed = repo->hasDocumentEmbeddingByHash(committedHash);
    REQUIRE(committed.has_value());
    CHECK(committed.value());
    auto stale = repo->hasDocumentEmbeddingByHash(staleHash);
    REQUIRE(stale.has_value());
    CHECK_FALSE(stale.value());

    coordinator.shutdown();
    io.stop();
    writerLoop.join();
    repo.reset();
}

TEST_CASE("WriteCoordinator: derivation completions publish only current tokens",
          "[unit][daemon][write-coordinator][embedding][derivation]") {
    KgCoordinatorFixture fix("yams_wc_derivation_");
    auto repo = std::make_shared<yams::metadata::MetadataRepository>(
        *fix.pool, nullptr, yams::metadata::MetadataRepository::SchemaBootstrapMode::AssumeReady);

    const std::string current = "wc-derivation-current";
    const std::string superseded = "wc-derivation-superseded";
    for (const auto& hash : {current, superseded}) {
        yams::metadata::DocumentInfo info;
        info.filePath = "/tmp/" + hash + ".txt";
        info.fileName = hash + ".txt";
        info.fileExtension = ".txt";
        info.fileSize = 16;
        info.sha256Hash = hash;
        info.mimeType = "text/plain";
        info.createdTime =
            std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
        info.modifiedTime = info.createdTime;
        info.indexedTime = info.createdTime;
        yams::metadata::populatePathDerivedFields(info);
        REQUIRE(repo->insertDocument(info).has_value());
    }
    auto tokens = repo->batchBeginDocumentEmbeddingDerivations({current, superseded}, "recipe");
    REQUIRE(tokens.has_value());
    REQUIRE(tokens.value().size() == 2);
    // A newer attempt on the second document makes its earlier token stale.
    REQUIRE(repo->beginDocumentEmbeddingDerivation(superseded, "recipe").has_value());

    boost::asio::io_context io;
    WriteCoordinator::Config config;
    config.maxBatchSize = 4;
    config.maxBatchDelayMs = std::chrono::milliseconds{1};
    config.channelCapacity = 8;
    WriteCoordinator coordinator(io, fix.kg, repo, config);
    coordinator.start();
    std::thread writerLoop([&io] { io.run(); });

    const auto before = coordinator.getStats();
    auto batch = std::make_unique<WriteBatch>();
    batch->source = "test/derivation_completion";
    CompleteDocumentEmbeddingsByHashesOp op;
    op.modelName = "model-x";
    op.derivations = tokens.value();
    batch->ops.emplace_back(std::move(op));
    coordinator.enqueue(std::move(batch));
    REQUIRE(coordinator.flush(std::chrono::seconds{10}).has_value());
    const auto after = coordinator.getStats();
    CHECK((after.embeddingStatusesUpdated - before.embeddingStatusesUpdated) == 1);

    auto ready = repo->hasDocumentEmbeddingByHash(current);
    REQUIRE(ready.has_value());
    CHECK(ready.value());
    auto stale = repo->hasDocumentEmbeddingByHash(superseded);
    REQUIRE(stale.has_value());
    CHECK_FALSE(stale.value());

    coordinator.shutdown();
    io.stop();
    if (writerLoop.joinable()) {
        writerLoop.join();
    }
    repo.reset();
}

TEST_CASE("WriteCoordinator: a contained graph op failure fails only its own completion",
          "[unit][daemon][write-coordinator][kg][graph-ingest]") {
    KgCoordinatorFixture fix("wc_kg_graph_contained_");
    boost::asio::io_context io;
    WriteCoordinator::Config config;
    config.maxBatchDelayMs = std::chrono::milliseconds{1};
    WriteCoordinator coordinator(io, fix.kg, {}, config);
    coordinator.start();
    std::thread writerLoop([&io] { io.run(); });

    // One batch, so both ops share one apply and one transaction.
    auto removal = std::make_shared<yams::daemon::GraphRemoveCompletion>();
    auto removalResult = removal->promise.get_future();
    auto ingest = std::make_shared<yams::daemon::GraphIngestCompletion>();
    auto ingestResult = ingest->promise.get_future();
    auto batch = std::make_unique<WriteBatch>();
    batch->source = "test/graph_contained";
    yams::daemon::DeleteGraphNamespaceOp badRemoval;
    badRemoval.completion = removal; // empty ns: fails before writing anything
    batch->ops.emplace_back(std::move(badRemoval));
    batch->ops.emplace_back(yams::daemon::UpsertNodesOp{{makeNode("plain:after")}});
    yams::daemon::IngestGraphOp goodIngest;
    goodIngest.nodes.push_back(makeNode("paper:ok"));
    goodIngest.completion = ingest;
    batch->ops.emplace_back(std::move(goodIngest));
    coordinator.enqueue(std::move(batch));

    // The failure belongs to the removal's caller, not to whoever flushes next.
    REQUIRE(coordinator.flush(std::chrono::seconds{10}).has_value());
    REQUIRE(removalResult.wait_for(std::chrono::seconds{10}) == std::future_status::ready);
    auto removed = removalResult.get();
    REQUIRE_FALSE(removed.has_value());
    CHECK(removed.error().code == yams::ErrorCode::InvalidArgument);
    auto ingested = ingestResult.get();
    REQUIRE(ingested.has_value());
    CHECK(ingested.value().nodesInserted == 1);

    for (const auto* key : {"plain:after", "paper:ok"}) {
        auto node = fix.kg->getNodeByKey(key);
        REQUIRE(node.has_value());
        CHECK(node.value().has_value());
    }

    coordinator.shutdown();
    io.stop();
    if (writerLoop.joinable()) {
        writerLoop.join();
    }
}

TEST_CASE("WriteCoordinator: graph op completions fail when the commit fails",
          "[unit][daemon][write-coordinator][kg][graph-ingest]") {
    KgCoordinatorFixture fix("wc_kg_graph_commit_");
    boost::asio::io_context io;
    WriteCoordinator::Config config;
    config.maxBatchDelayMs = std::chrono::milliseconds{1};
    WriteCoordinator coordinator(io, fix.kg, {}, config);
    coordinator.testing_setBeforeKgCommitHook(
        []() -> yams::Result<void> { return yams::Error{yams::ErrorCode::DatabaseError, "boom"}; });
    coordinator.start();
    std::thread writerLoop([&io] { io.run(); });

    auto ingest = std::make_shared<yams::daemon::GraphIngestCompletion>();
    auto ingestResult = ingest->promise.get_future();
    auto batch = std::make_unique<WriteBatch>();
    batch->source = "test/graph_commit_failure";
    yams::daemon::IngestGraphOp op;
    op.nodes.push_back(makeNode("paper:rolled-back"));
    op.completion = ingest;
    batch->ops.emplace_back(std::move(op));
    coordinator.enqueue(std::move(batch));

    REQUIRE(ingestResult.wait_for(std::chrono::seconds{10}) == std::future_status::ready);
    auto result = ingestResult.get();
    REQUIRE_FALSE(result.has_value());
    CHECK(result.error().message == "boom");
    auto node = fix.kg->getNodeByKey("paper:rolled-back");
    REQUIRE(node.has_value());
    CHECK_FALSE(node.value().has_value());

    coordinator.shutdown();
    io.stop();
    if (writerLoop.joinable()) {
        writerLoop.join();
    }
}

namespace {

struct GraphCoordinatorRun {
    explicit GraphCoordinatorRun(std::shared_ptr<yams::metadata::KnowledgeGraphStore> kg) {
        WriteCoordinator::Config config;
        config.maxBatchDelayMs = std::chrono::milliseconds{1};
        coordinator = std::make_unique<WriteCoordinator>(io, std::move(kg), nullptr, config);
        coordinator->start();
        writer = std::thread([this] { io.run(); });
    }
    ~GraphCoordinatorRun() {
        coordinator->shutdown();
        io.stop();
        if (writer.joinable()) {
            writer.join();
        }
    }
    boost::asio::io_context io;
    std::unique_ptr<WriteCoordinator> coordinator;
    std::thread writer;
};

yams::metadata::KGNode nsNode(const std::string& key, const std::string& ns) {
    auto node = makeNode(key);
    node.properties = std::string(R"({"ns":")") + ns + "\"}";
    return node;
}

void execOn(const std::string& dbPath, const std::string& sql) {
    yams::metadata::Database db;
    REQUIRE(db.open(dbPath, yams::metadata::ConnectionMode::ReadWrite));
    REQUIRE(db.execute(sql));
    db.close();
}

} // namespace

TEST_CASE("WriteCoordinator: a deferred edge after a namespace removal does not reuse ids",
          "[unit][daemon][write-coordinator][kg][graph-ingest]") {
    KgCoordinatorFixture fix("wc_kg_graph_stale_ids_");
    REQUIRE(fix.kg->upsertNodes({nsNode("paper:gone", "pb"), makeNode("plain:target")}));
    GraphCoordinatorRun run(fix.kg);

    // Same batch: the prefetch resolves paper:gone before the removal deletes it.
    auto removal = std::make_shared<yams::daemon::GraphRemoveCompletion>();
    auto removed = removal->promise.get_future();
    auto batch = std::make_unique<WriteBatch>();
    batch->source = "test/graph_stale_ids";
    yams::daemon::DeleteGraphNamespaceOp op;
    op.ns = "pb";
    op.includeForeignEdges = true;
    op.completion = removal;
    batch->ops.emplace_back(std::move(op));
    yams::daemon::DeferredEdgeOp edge;
    edge.srcNodeKey = "paper:gone";
    edge.dstNodeKey = "plain:target";
    edge.relation = "after_remove";
    batch->ops.emplace_back(yams::daemon::AddDeferredEdgesOp{{edge}});
    run.coordinator->enqueue(std::move(batch));

    REQUIRE(run.coordinator->flush(std::chrono::seconds{10}).has_value());
    auto result = removed.get();
    REQUIRE(result.has_value());
    CHECK(result.value().nodesDeleted == 1);
    CHECK(queryEdgesForRelation(fix.dbPath, "after_remove").count == 0);
}

TEST_CASE("WriteCoordinator: a mid-op ingest failure undoes the op's earlier writes",
          "[unit][daemon][write-coordinator][kg][graph-ingest]") {
    KgCoordinatorFixture fix("wc_kg_graph_midop_");
    execOn(fix.dbPath, "CREATE TRIGGER fail_boom BEFORE INSERT ON kg_edges "
                       "WHEN NEW.relation = 'boom' BEGIN SELECT RAISE(ABORT, 'boom edge'); END");
    GraphCoordinatorRun run(fix.kg);
    const auto before = run.coordinator->getStats();

    auto ingest = std::make_shared<yams::daemon::GraphIngestCompletion>();
    auto ingested = ingest->promise.get_future();
    auto batch = std::make_unique<WriteBatch>();
    batch->source = "test/graph_midop";
    yams::daemon::IngestGraphOp op;
    op.nodes = {nsNode("paper:a", "pb"), nsNode("paper:b", "pb")};
    yams::daemon::DeferredEdgeOp edge;
    edge.srcNodeKey = "paper:a";
    edge.dstNodeKey = "paper:b";
    edge.relation = "boom";
    edge.properties = std::string(R"({"ns":"pb"})");
    op.edges = {edge};
    op.completion = ingest;
    batch->ops.emplace_back(std::move(op));
    batch->ops.emplace_back(yams::daemon::UpsertNodesOp{{makeNode("plain:survivor")}});
    run.coordinator->enqueue(std::move(batch));

    REQUIRE(run.coordinator->flush(std::chrono::seconds{10}).has_value());
    auto result = ingested.get();
    REQUIRE_FALSE(result.has_value());
    CHECK(result.error().message.find("boom edge") != std::string::npos);
    CHECK(ingest->failedStage == yams::daemon::GraphIngestCompletion::Stage::Edges);
    for (const auto* key : {"paper:a", "paper:b"}) {
        auto node = fix.kg->getNodeByKey(key);
        REQUIRE(node.has_value());
        CHECK_FALSE(node.value().has_value()); // written in the node stage, then undone
    }
    auto survivor = fix.kg->getNodeByKey("plain:survivor");
    REQUIRE(survivor.has_value());
    CHECK(survivor.value().has_value());
    // A rolled-back op contributes nothing to the write counters.
    CHECK(run.coordinator->getStats().nodesUpserted - before.nodesUpserted == 1);
}

TEST_CASE("WriteCoordinator: a failed savepoint rollback aborts the whole apply",
          "[unit][daemon][write-coordinator][kg][graph-ingest]") {
    KgCoordinatorFixture fix("wc_kg_graph_abort_");
    // RAISE(ROLLBACK) ends the whole transaction, so the op's ROLLBACK TO has nothing to undo.
    execOn(fix.dbPath, "CREATE TRIGGER kill_tx BEFORE INSERT ON kg_edges "
                       "WHEN NEW.relation = 'kill' BEGIN SELECT RAISE(ROLLBACK, 'tx gone'); END");
    GraphCoordinatorRun run(fix.kg);

    auto ingest = std::make_shared<yams::daemon::GraphIngestCompletion>();
    auto ingested = ingest->promise.get_future();
    auto later = std::make_shared<yams::daemon::GraphIngestCompletion>();
    auto laterResult = later->promise.get_future();
    auto batch = std::make_unique<WriteBatch>();
    batch->source = "test/graph_abort";
    batch->ops.emplace_back(yams::daemon::UpsertNodesOp{{makeNode("plain:before")}});
    yams::daemon::IngestGraphOp op;
    op.nodes = {nsNode("paper:x", "pb"), nsNode("paper:y", "pb")};
    yams::daemon::DeferredEdgeOp edge;
    edge.srcNodeKey = "paper:x";
    edge.dstNodeKey = "paper:y";
    edge.relation = "kill";
    edge.properties = std::string(R"({"ns":"pb"})");
    op.edges = {edge};
    op.completion = ingest;
    batch->ops.emplace_back(std::move(op));
    yams::daemon::IngestGraphOp after;
    after.nodes = {nsNode("paper:after", "pb")};
    after.completion = later;
    batch->ops.emplace_back(std::move(after));
    run.coordinator->enqueue(std::move(batch));

    auto flushed = run.coordinator->flush(std::chrono::seconds{10});
    CHECK_FALSE(flushed.has_value());
    REQUIRE_FALSE(ingested.get().has_value());
    auto afterResult = laterResult.get();
    REQUIRE_FALSE(afterResult.has_value()); // never ran outside a transaction
    CHECK(afterResult.error().message.find("aborted") != std::string::npos);
    for (const auto* key : {"plain:before", "paper:x", "paper:after"}) {
        auto node = fix.kg->getNodeByKey(key);
        REQUIRE(node.has_value());
        INFO(key);
        CHECK_FALSE(node.value().has_value());
    }
}

TEST_CASE("WriteCoordinator: graph unlink removes only owned edges and honors dry-run",
          "[unit][daemon][write-coordinator][kg][graph-link]") {
    KgCoordinatorFixture fix("wc_kg_graph_unlink_");
    REQUIRE(fix.kg->upsertNodes({nsNode("paper:src", "pb"), nsNode("paper:dst", "pb")}));
    GraphCoordinatorRun run(fix.kg);

    auto ingest = std::make_shared<yams::daemon::GraphIngestCompletion>();
    auto ingested = ingest->promise.get_future();
    auto ingestBatch = std::make_unique<WriteBatch>();
    ingestBatch->source = "test/graph_unlink_seed";
    yams::daemon::IngestGraphOp ingestOp;
    ingestOp.skipExistingNodes = true;
    ingestOp.ns = "opencode-blackboard";
    ingestOp.edges.push_back(makeDeferredEdge("paper:src", "paper:dst", "supports", 1.0f,
                                              std::string(R"({"ns":"opencode-blackboard"})")));
    ingestOp.completion = ingest;
    ingestBatch->ops.emplace_back(std::move(ingestOp));
    run.coordinator->enqueue(std::move(ingestBatch));
    REQUIRE(ingested.wait_for(std::chrono::seconds{10}) == std::future_status::ready);
    REQUIRE(ingested.get().has_value());

    const auto unlink = [&](const std::string& ns, bool dryRun) {
        auto completion = std::make_shared<yams::daemon::GraphUnlinkCompletion>();
        auto future = completion->promise.get_future();
        auto batch = std::make_unique<WriteBatch>();
        batch->source = "test/graph_unlink";
        yams::daemon::DeleteGraphEdgeOp op;
        op.srcNodeKey = "paper:src";
        op.dstNodeKey = "paper:dst";
        op.relation = "supports";
        op.ns = ns;
        op.dryRun = dryRun;
        op.completion = completion;
        batch->ops.emplace_back(std::move(op));
        run.coordinator->enqueue(std::move(batch));
        REQUIRE(run.coordinator->flush(std::chrono::seconds{10}).has_value());
        REQUIRE(future.wait_for(std::chrono::seconds{10}) == std::future_status::ready);
        auto result = future.get();
        REQUIRE(result.has_value());
        return result.value();
    };

    auto wrong = unlink("other", false);
    CHECK(wrong.matched);
    CHECK(wrong.refused);
    CHECK(wrong.refuseReason == "ns_mismatch");
    CHECK_FALSE(wrong.removed);
    CHECK(queryEdgesForRelation(fix.dbPath, "supports").count == 1);

    auto dry = unlink("opencode-blackboard", true);
    CHECK(dry.matched);
    CHECK_FALSE(dry.removed);
    CHECK(dry.dryRun);
    CHECK(queryEdgesForRelation(fix.dbPath, "supports").count == 1);

    auto removed = unlink("opencode-blackboard", false);
    CHECK(removed.matched);
    CHECK(removed.removed);
    CHECK_FALSE(removed.refused);
    CHECK(queryEdgesForRelation(fix.dbPath, "supports").count == 0);

    auto again = unlink("opencode-blackboard", false);
    CHECK_FALSE(again.matched);

    // Empty namespace/relation are rejected without touching the edge.
    auto malformed = [&](const std::string& ns, const std::string& relation) {
        auto completion = std::make_shared<yams::daemon::GraphUnlinkCompletion>();
        auto future = completion->promise.get_future();
        auto batch = std::make_unique<WriteBatch>();
        batch->source = "test/graph_unlink_malformed";
        yams::daemon::DeleteGraphEdgeOp op;
        op.srcNodeKey = "paper:src";
        op.dstNodeKey = "paper:dst";
        op.relation = relation;
        op.ns = ns;
        op.completion = completion;
        batch->ops.emplace_back(std::move(op));
        run.coordinator->enqueue(std::move(batch));
        REQUIRE(run.coordinator->flush(std::chrono::seconds{10}).has_value());
        REQUIRE(future.wait_for(std::chrono::seconds{10}) == std::future_status::ready);
        return future.get();
    };
    auto emptyNs = malformed("", "supports");
    REQUIRE_FALSE(emptyNs.has_value());
    CHECK(emptyNs.error().code == yams::ErrorCode::InvalidArgument);
    auto emptyRelation = malformed("opencode-blackboard", "");
    REQUIRE_FALSE(emptyRelation.has_value());
    CHECK(emptyRelation.error().code == yams::ErrorCode::InvalidArgument);

    // An un-namespaced edge is refused as unowned, and dry-run/refused do not count deletions.
    REQUIRE(fix.kg->upsertNodes(
        {nsNode("paper:unowned-src", "pb"), nsNode("paper:unowned-dst", "pb")}));
    auto unownedIngest = std::make_shared<yams::daemon::GraphIngestCompletion>();
    auto unownedFuture = unownedIngest->promise.get_future();
    auto unownedBatch = std::make_unique<WriteBatch>();
    unownedBatch->source = "test/graph_unlink_unowned_seed";
    yams::daemon::IngestGraphOp unownedOp;
    unownedOp.skipExistingNodes = true;
    unownedOp.edges.push_back(
        makeDeferredEdge("paper:unowned-src", "paper:unowned-dst", "mentions", 1.0f));
    unownedOp.completion = unownedIngest;
    unownedBatch->ops.emplace_back(std::move(unownedOp));
    run.coordinator->enqueue(std::move(unownedBatch));
    REQUIRE(unownedFuture.wait_for(std::chrono::seconds{10}) == std::future_status::ready);
    REQUIRE(unownedFuture.get().has_value());

    const auto statsBefore = run.coordinator->getStats();
    auto unownedCompletion = std::make_shared<yams::daemon::GraphUnlinkCompletion>();
    auto unownedFutureResult = unownedCompletion->promise.get_future();
    auto unownedDeleteBatch = std::make_unique<WriteBatch>();
    unownedDeleteBatch->source = "test/graph_unlink_unowned";
    yams::daemon::DeleteGraphEdgeOp unownedOpDelete;
    unownedOpDelete.srcNodeKey = "paper:unowned-src";
    unownedOpDelete.dstNodeKey = "paper:unowned-dst";
    unownedOpDelete.relation = "mentions";
    unownedOpDelete.ns = "opencode-blackboard";
    unownedOpDelete.completion = unownedCompletion;
    unownedDeleteBatch->ops.emplace_back(std::move(unownedOpDelete));
    run.coordinator->enqueue(std::move(unownedDeleteBatch));
    REQUIRE(run.coordinator->flush(std::chrono::seconds{10}).has_value());
    REQUIRE(unownedFutureResult.wait_for(std::chrono::seconds{10}) == std::future_status::ready);
    auto unownedResult = unownedFutureResult.get();
    REQUIRE(unownedResult.has_value());
    CHECK(unownedResult.value().matched);
    CHECK(unownedResult.value().refused);
    CHECK(unownedResult.value().refuseReason == "unowned");
    CHECK(run.coordinator->getStats().edgesDeleted == statsBefore.edgesDeleted);
}

TEST_CASE("WriteCoordinator: graph ops without a KG store fail with a KG error",
          "[unit][daemon][write-coordinator][kg][graph-ingest]") {
    GraphCoordinatorRun run(nullptr);
    auto ingest = std::make_shared<yams::daemon::GraphIngestCompletion>();
    auto ingested = ingest->promise.get_future();
    auto batch = std::make_unique<WriteBatch>();
    batch->source = "test/graph_no_kg";
    yams::daemon::IngestGraphOp op;
    op.nodes = {makeNode("paper:none")};
    op.completion = ingest;
    batch->ops.emplace_back(std::move(op));
    run.coordinator->enqueue(std::move(batch));

    REQUIRE(ingested.wait_for(std::chrono::seconds{10}) == std::future_status::ready);
    auto result = ingested.get();
    REQUIRE_FALSE(result.has_value());
    CHECK(result.error().message == "Knowledge graph store unavailable");
}

TEST_CASE("WriteCoordinator: pressureAdjustedBatchLimit scales down under pressure and drains on "
          "stop",
          "[unit][daemon][write-coordinator][resource-governor]") {
    using yams::daemon::ResourcePressureLevel;
    using yams::daemon::WriteCoordinator;

    CHECK(WriteCoordinator::pressureAdjustedBatchLimit(64, ResourcePressureLevel::Normal, false) ==
          64);
    CHECK(WriteCoordinator::pressureAdjustedBatchLimit(64, ResourcePressureLevel::Warning, false) ==
          64);
    CHECK(WriteCoordinator::pressureAdjustedBatchLimit(64, ResourcePressureLevel::Critical,
                                                       false) == 16);
    CHECK(WriteCoordinator::pressureAdjustedBatchLimit(64, ResourcePressureLevel::Emergency,
                                                       false) == 1);
    // Forward progress floor even for small base limits.
    CHECK(WriteCoordinator::pressureAdjustedBatchLimit(2, ResourcePressureLevel::Critical, false) ==
          1);
    // Shutdown drain keeps full batch speed.
    CHECK(WriteCoordinator::pressureAdjustedBatchLimit(64, ResourcePressureLevel::Emergency,
                                                       true) == 64);
}

TEST_CASE("WriteCoordinator: deferred node-key prefetch does not self-deadlock on "
          "single-connection pool",
          "[unit][daemon][write-coordinator][kg][dedup]") {
    KgCoordinatorFixture fix("wc_kg_single_conn_", /*maxConnections=*/1);
    const auto start = std::chrono::steady_clock::now();
    runDuplicateEdgeScenario(fix, true);
    const auto elapsed = std::chrono::steady_clock::now() - start;

    CHECK(elapsed < std::chrono::seconds{5});
    auto row = queryEdgesForRelation(fix.dbPath, "dup_relation");
    CHECK((row.count == 1));
    CHECK((row.weight == 5.0));
}
