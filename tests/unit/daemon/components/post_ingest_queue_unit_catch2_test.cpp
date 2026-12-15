// PostIngestQueue unit tests (Catch2)
// Tests LruCache template class and PostIngestQueue stage constants

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <chrono>
#include <future>
#include <string>
#include <thread>

#include <nlohmann/json.hpp>

#include "src/daemon/components/post_ingest_nl_graph_builder.h"
#include <yams/daemon/components/GraphComponent.h>
#include <yams/daemon/components/PostIngestQueue.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/components/WorkCoordinator.h>
#include <yams/daemon/resource/external_entity_provider_adapter.h>
#include <yams/metadata/path_utils.h>

using namespace yams::daemon;
using namespace std::chrono_literals;

// ============================================================================
// PostIngestQueue Clean-Room Contracts
// ============================================================================

TEST_CASE("PostIngestQueue resume notifications drain paused extraction work and quiesce",
          "[daemon][post-ingest][lifecycle][wake-timer][catch2]") {
    auto& bus = InternalEventBus::instance();
    auto normal = bus.get_or_create_channel<InternalEventBus::PostIngestTask>("post_ingest", 8);
    auto rpc = bus.get_or_create_channel<InternalEventBus::PostIngestTask>("post_ingest_rpc", 8);
    InternalEventBus::PostIngestTask stale;
    while (normal->try_pop(stale)) {
    }
    while (rpc->try_pop(stale)) {
    }

    WorkCoordinator coordinator;
    coordinator.start(1);
    {
        PostIngestQueue queue{nullptr, nullptr, {}, nullptr, nullptr, &coordinator, nullptr, 8};
        queue.pauseStage(PostIngestQueue::Stage::Extraction);
        queue.start();

        auto firstDrain = std::make_shared<std::promise<void>>();
        auto firstDrained = firstDrain->get_future();
        queue.setDrainCallback([firstDrain]() { firstDrain->set_value(); });
        REQUIRE(
            queue.tryEnqueue(PostIngestQueue::Task{.hash = "resume-one", .mime = "text/plain"}));
        CHECK(queue.failed() == 0);
        CHECK(queue.size() == 1);

        queue.resumeStage(PostIngestQueue::Stage::Extraction);
        REQUIRE(firstDrained.wait_for(500ms) == std::future_status::ready);
        CHECK(queue.failed() == 1);
        CHECK(queue.size() == 0);

        queue.pauseAll();
        auto secondDrain = std::make_shared<std::promise<void>>();
        auto secondDrained = secondDrain->get_future();
        queue.setDrainCallback([secondDrain]() { secondDrain->set_value(); });
        REQUIRE(
            queue.tryEnqueue(PostIngestQueue::Task{.hash = "resume-all", .mime = "text/plain"}));
        CHECK(queue.size() == 1);

        queue.resumeAll();
        REQUIRE(secondDrained.wait_for(500ms) == std::future_status::ready);
        CHECK(queue.failed() == 2);
        CHECK(queue.size() == 0);
        queue.setDrainCallback({});
        queue.stop();

        queue.pauseStage(PostIngestQueue::Stage::Extraction);
        queue.start();
        auto restartedDrain = std::make_shared<std::promise<void>>();
        auto restartedDrained = restartedDrain->get_future();
        queue.setDrainCallback([restartedDrain]() { restartedDrain->set_value(); });
        REQUIRE(queue.tryEnqueue(
            PostIngestQueue::Task{.hash = "resume-restarted", .mime = "text/plain"}));
        CHECK(queue.size() == 1);
        queue.resumeStage(PostIngestQueue::Stage::Extraction);
        REQUIRE(restartedDrained.wait_for(500ms) == std::future_status::ready);
        CHECK(queue.failed() == 3);
        CHECK(queue.size() == 0);
        queue.setDrainCallback({});
        queue.stop();
    }
    coordinator.stop();
    coordinator.join();
}

TEST_CASE("PostIngestQueue rejects and accounts KG admission after stop",
          "[daemon][post-ingest][lifecycle][catch2]") {
    PostIngestQueue queue{nullptr, nullptr, {}, nullptr, nullptr, nullptr, nullptr, 8};
    queue.stop();

    auto& bus = InternalEventBus::instance();
    const auto queuedBefore = bus.kgQueued();
    const auto droppedBefore = bus.kgDropped();
    PostIngestQueue::PreparedMetadataEntry entry;
    entry.documentId = 7;
    entry.hash = "after-stop";
    entry.filePath = "/tmp/after-stop.txt";
    entry.shouldDispatchKg = true;
    queue.testing_dispatchNonEmbeddingStages(entry);

    CHECK(bus.kgQueued() == queuedBefore);
    CHECK(bus.kgDropped() == droppedBefore + 1);
}

TEST_CASE("PostIngestQueue shares KG completion across graph and title dispatch",
          "[daemon][post-ingest][kg-completion][catch2]") {
    auto& bus = InternalEventBus::instance();
    auto kgChannel = bus.get_or_create_channel<InternalEventBus::KgJob>("kg_jobs", 4096);
    auto titleChannel =
        bus.get_or_create_channel<InternalEventBus::TitleExtractionJob>("title_extraction", 4096);
    InternalEventBus::KgJob staleKg;
    while (kgChannel->try_pop(staleKg)) {
    }
    InternalEventBus::TitleExtractionJob staleTitle;
    while (titleChannel->try_pop(staleTitle)) {
    }

    auto graph = std::make_shared<GraphComponent>(nullptr, nullptr);
    PostIngestQueue queue{nullptr, nullptr, {}, nullptr, graph, nullptr, nullptr, 8};
    PostIngestQueue::PreparedMetadataEntry entry;
    entry.documentId = 42;
    entry.hash = "shared-dispatch";
    entry.knowledgeGraphToken = "shared-dispatch-token";
    entry.filePath = "/tmp/shared-dispatch.txt";
    entry.shouldDispatchKg = true;
    entry.shouldDispatchTitle = true;
    entry.titleTextSnippet = "shared dispatch";

    queue.testing_dispatchNonEmbeddingStages(entry);

    InternalEventBus::KgJob kgJob;
    REQUIRE(kgChannel->try_pop(kgJob));
    InternalEventBus::TitleExtractionJob titleJob;
    REQUIRE(titleChannel->try_pop(titleJob));
    REQUIRE(kgJob.knowledgeGraphCompletion != nullptr);
    CHECK(titleJob.knowledgeGraphCompletion == kgJob.knowledgeGraphCompletion);
    CHECK(kgJob.knowledgeGraphToken == entry.knowledgeGraphToken);
    CHECK(titleJob.knowledgeGraphToken == entry.knowledgeGraphToken);
    queue.stop();
}

TEST_CASE("PostIngestQueue entity stage leaves the shared content buffer intact",
          "[daemon][post-ingest][entity][catch2]") {
    // dispatchNonEmbeddingStages hands one shared_ptr<vector<byte>> to the KG, symbol,
    // and entity channels. Any consumer that moves out of it starves the others.
    PostIngestQueue queue{nullptr, nullptr, {}, nullptr, nullptr, nullptr, nullptr, 8};
    queue.stop();
    auto provider = std::make_shared<ExternalEntityProviderAdapter>(
        nullptr, "fake-entity-plugin", "fake.getEntities", std::vector<std::string>{".bin"});
    queue.setEntityProviders({provider});

    const std::string payload = "shared content bytes";
    auto shared = std::make_shared<std::vector<std::byte>>(payload.size());
    std::transform(payload.begin(), payload.end(), shared->begin(),
                   [](char c) { return static_cast<std::byte>(c); });
    const auto expectedSize = shared->size();

    InternalEventBus::EntityExtractionJob first;
    first.hash = "shared-buffer-hash";
    first.documentId = 1;
    first.filePath = "a.bin";
    first.extension = ".bin";
    first.contentBytes = shared;
    InternalEventBus::EntityExtractionJob second = first;

    std::vector<InternalEventBus::EntityExtractionJob> jobs;
    jobs.push_back(std::move(first));
    jobs.push_back(std::move(second));
    queue.testing_processEntityExtractionBatch(std::move(jobs));

    CHECK(shared->size() == expectedSize);
}

TEST_CASE("PostIngestQueue stage constants", "[daemon][post-ingest][catch2]") {
    CHECK(PostIngestQueue::kStageCount == 5);
    CHECK(PostIngestQueue::kLimiterCount == 6);
}

TEST_CASE("PostIngestQueue stage names", "[daemon][post-ingest][catch2]") {
    CHECK(std::string(PostIngestQueue::kStageNames[0]) == "Extraction");
    CHECK(std::string(PostIngestQueue::kStageNames[1]) == "KnowledgeGraph");
    CHECK(std::string(PostIngestQueue::kStageNames[2]) == "Symbol");
    CHECK(std::string(PostIngestQueue::kStageNames[3]) == "Entity");
    CHECK(std::string(PostIngestQueue::kStageNames[4]) == "Title");
}

TEST_CASE("PostIngestQueue Stage enum values", "[daemon][post-ingest][catch2]") {
    CHECK(static_cast<uint8_t>(PostIngestQueue::Stage::Extraction) == 0);
    CHECK(static_cast<uint8_t>(PostIngestQueue::Stage::KnowledgeGraph) == 1);
    CHECK(static_cast<uint8_t>(PostIngestQueue::Stage::Symbol) == 2);
    CHECK(static_cast<uint8_t>(PostIngestQueue::Stage::Entity) == 3);
    CHECK(static_cast<uint8_t>(PostIngestQueue::Stage::Title) == 4);
}

TEST_CASE("SpscQueue failed rvalue push preserves the value for retry",
          "[daemon][post-ingest][queue][catch2]") {
    SpscQueue<std::string> queue(2);
    REQUIRE(queue.try_push(std::string{"occupied"}));

    std::string retry = "preserved";
    CHECK_FALSE(queue.try_push(std::move(retry)));
    CHECK(retry == "preserved");

    std::string popped;
    REQUIRE(queue.try_pop(popped));
    REQUIRE(queue.push_wait(std::move(retry), 1ms));
    REQUIRE(queue.try_pop(popped));
    CHECK(popped == "preserved");
}

namespace {
yams::search::QueryConcept makeConcept(const std::string& text, const std::string& type,
                                       float confidence, const std::string& source) {
    const auto start = source.find(text);
    REQUIRE(start != std::string::npos);
    return {text, type, confidence, static_cast<std::uint32_t>(start),
            static_cast<std::uint32_t>(start + text.size())};
}

const yams::metadata::KGNode& findNode(const DeferredKGBatch& batch, std::string_view key) {
    const auto it = std::find_if(batch.nodes.begin(), batch.nodes.end(),
                                 [&](const auto& node) { return node.nodeKey == key; });
    REQUIRE(it != batch.nodes.end());
    return *it;
}

const DeferredEdge& findEdge(const DeferredKGBatch& batch, std::string_view source,
                             std::string_view target, std::string_view relation) {
    const auto it =
        std::find_if(batch.deferredEdges.begin(), batch.deferredEdges.end(), [&](const auto& edge) {
            return edge.srcNodeKey == source && edge.dstNodeKey == target &&
                   edge.relation == relation;
        });
    REQUIRE(it != batch.deferredEdges.end());
    return *it;
}

} // namespace

TEST_CASE("Post-ingest NL graph builder preserves graph schema and metric deltas",
          "[daemon][post-ingest][graph-builder][catch2]") {
    const std::string text =
        "TP53 response in lung cancer\nTP53 regulates apoptosis in epithelial cells. "
        "Aspirin treatment reduced lung cancer progression.";
    PostIngestNlGraphContext context{
        .hash = "abc123",
        .documentId = 42,
        .textSnippet = text,
        .fallbackTitle = "TP53 response in lung cancer",
        .filePath = "papers/study.txt",
        .language = std::string("e") + static_cast<char>(0xFF),
        .titleConfidence = 0.9f,
        .lastSeen = 123456,
    };
    std::vector<yams::search::QueryConcept> concepts{
        makeConcept("lung cancer", "disease", 0.82f, text),
        makeConcept("Aspirin", "drug", 0.88f, text),
        makeConcept("TP53", "gene", 0.95f, text),
    };

    auto built = buildPostIngestNlGraph(context, concepts);
    REQUIRE(built.batch);
    const auto& batch = *built.batch;
    const auto expectedPath =
        yams::metadata::computePathDerivedValues(context.filePath).normalizedPath;

    CHECK(batch.sourceFile == expectedPath);
    CHECK(batch.documentIdToDelete == 42);
    const auto& docNode = findNode(batch, "doc:abc123");
    CHECK(docNode.label == "papers/study.txt");
    const auto docProperties = nlohmann::json::parse(*docNode.properties);
    CHECK(docProperties["hash"] == "abc123");
    CHECK(docProperties["path"] == expectedPath);
    CHECK(docProperties["language"] == "e?");
    findNode(batch, "path:file:" + expectedPath);
    findNode(batch, "segment:title:abc123");
    findNode(batch, "segment:summary:abc123");
    findNode(batch, "segment:body:abc123:1");
    const auto& containsTitle =
        findEdge(batch, "doc:abc123", "segment:title:abc123", "contains_segment");
    CHECK(containsTitle.weight == 0.9f);
    const auto containsProperties = nlohmann::json::parse(*containsTitle.properties);
    CHECK(containsProperties["source"] == "gliner");
    CHECK(containsProperties["region"] == "title");
    CHECK(containsProperties["confidence"] == 0.9f);

    const auto& gene = findNode(batch, "nl_entity:gene:tp53");
    const auto geneProps = nlohmann::json::parse(*gene.properties);
    CHECK(geneProps["entity_text"] == "TP53");
    CHECK(geneProps["entity_type"] == "gene");
    CHECK(geneProps["last_seen"] == 123456);

    CHECK(std::any_of(batch.aliases.begin(), batch.aliases.end(), [](const auto& alias) {
        return alias.alias == "tp53" && alias.source == "gliner.surface|nl_entity:gene:tp53" &&
               alias.confidence == 0.95f;
    }));
    CHECK(std::any_of(
        batch.deferredDocEntities.begin(), batch.deferredDocEntities.end(), [](const auto& entity) {
            return entity.documentId == 42 && entity.entityText == "TP53" &&
                   entity.nodeKey == "nl_entity:gene:tp53" && entity.extractor == "gliner_title_nl";
        }));
    CHECK(std::any_of(batch.deferredEdges.begin(), batch.deferredEdges.end(), [](const auto& edge) {
        return edge.srcNodeKey == "nl_entity:gene:tp53" && edge.dstNodeKey == "doc:abc123" &&
               edge.relation == "title_mentions" && edge.weight == 1.0f;
    }));
    CHECK(std::any_of(batch.deferredEdges.begin(), batch.deferredEdges.end(), [](const auto& edge) {
        return edge.srcNodeKey == "nl_entity:drug:aspirin" &&
               edge.relation == "mentioned_in_segment" &&
               nlohmann::json::parse(*edge.properties)["region"] == "body_claim";
    }));
    const auto& primary = findEdge(batch, "nl_entity:gene:tp53", "doc:abc123", "primary_topic_of");
    CHECK(primary.weight == 1.0f);
    const auto primaryProperties = nlohmann::json::parse(*primary.properties);
    CHECK(primaryProperties["title_overlap"] == true);
    CHECK(primaryProperties["entity_type"] == "gene");
    const auto& coMention = findEdge(batch, "nl_entity:gene:tp53", "nl_entity:disease:lung cancer",
                                     "co_occurs_biomedical");
    CHECK(coMention.weight > 0.69f);
    CHECK(coMention.weight < 0.70f);
    const auto coMentionProperties = nlohmann::json::parse(*coMention.properties);
    CHECK(coMentionProperties["lhs_type"] == "gene");
    CHECK(coMentionProperties["rhs_type"] == "disease");
    CHECK(coMentionProperties["scope"] == "title");
    CHECK(coMentionProperties["provenance"]["source"] == "gliner");

    CHECK(built.metrics.segmentNodesCreated == 3);
    CHECK(built.metrics.bodySegmentNodesCreated == 1);
    CHECK(built.metrics.segmentEdgesCreated == 6);
    CHECK(built.metrics.entitySegmentEdgesCreated == 3);
    CHECK(built.metrics.bodyEntitySegmentEdgesCreated == 1);
    CHECK(built.metrics.deferredDocEntitiesQueued == 3);
    CHECK(built.metrics.entities == 3);
    CHECK(built.metrics.highValueEntities == 3);
    CHECK(built.metrics.primaryTopicEdges == 3);
    CHECK(built.metrics.coMentionEdges == 3);
}

TEST_CASE("Post-ingest NL graph builder bounds edges without prescribing equal-confidence order",
          "[daemon][post-ingest][graph-builder][catch2]") {
    const std::string text =
        "Topic overview\nGene0 Gene1 Gene2 Gene3 Gene4 Gene5 Gene6 Gene7 Gene8 Gene9 are linked "
        "in this sufficiently long body claim.";
    PostIngestNlGraphContext context{
        .hash = "stable",
        .documentId = 7,
        .textSnippet = text,
        .fallbackTitle = "Topic overview",
        .filePath = "/tmp/stable.txt",
        .language = "en",
        .titleConfidence = std::nullopt,
        .lastSeen = 99,
    };
    std::vector<yams::search::QueryConcept> concepts;
    for (int i = 9; i >= 0; --i) {
        concepts.push_back(makeConcept("Gene" + std::to_string(i), "gene", 0.9f, text));
    }
    auto reversed = concepts;
    std::reverse(reversed.begin(), reversed.end());

    auto first = buildPostIngestNlGraph(context, concepts);
    auto second = buildPostIngestNlGraph(context, reversed);

    for (const auto* built : {&first, &second}) {
        CHECK(built->metrics.primaryTopicEdges == 3);
        CHECK(built->metrics.coMentionEdges == 16);
        REQUIRE(built->batch);
        CHECK(std::count_if(
                  built->batch->nodes.begin(), built->batch->nodes.end(),
                  [](const auto& node) { return node.nodeKey.starts_with("nl_entity:"); }) == 10);
    }
}

TEST_CASE("PostIngestQueue invokes lexical delta callback on commitBatchResults before full drain",
          "[daemon][post-ingest][lexical-delta][catch2]") {
    WorkCoordinator coordinator;
    PostIngestQueue queue(nullptr, nullptr, {}, nullptr, nullptr, &coordinator, nullptr, 16);

    bool drainCalled = false;
    queue.setDrainCallback([&]() { drainCalled = true; });

    std::size_t committedTotal = 0;
    std::size_t callbackCalls = 0;
    queue.setLexicalDeltaCommittedCallback([&](std::size_t completedDocs) {
        ++callbackCalls;
        committedTotal += completedDocs;
    });

    std::vector<PostIngestQueue::PreparedMetadataEntry> entries;
    std::vector<PostIngestQueue::ExtractionFailure> failures;
    failures.push_back(PostIngestQueue::ExtractionFailure{1, "hash-a", "extract failed"});
    failures.push_back(PostIngestQueue::ExtractionFailure{2, "hash-b", "extract failed"});

    queue.testing_commitBatchResults(entries, failures);

    CHECK(callbackCalls == 1);
    CHECK(committedTotal == 2);
    CHECK_FALSE(drainCalled);
}

TEST_CASE(
    "ExtractionRouter supports priority, first-match Extract, fanout Enrich, and runtime edits",
    "[daemon][post-ingest][router][catch2]") {
    struct MockDoc {
        std::string mime;
        std::vector<std::string> visited;
    };
    struct MockCtx {
        std::vector<std::string> order;
    };

    ExtractionRouter<MockDoc, MockCtx> router;
    router.upsert({
        .name = "fallback_extract",
        .phase = ExtractionRoutePhase::Extract,
        .priority = 10,
        .enabled = true,
        .match = [](const MockDoc&) { return true; },
        .run =
            [](std::span<MockDoc* const> docs, MockCtx& ctx) {
                ctx.order.push_back("fallback_extract");
                for (auto* d : docs) {
                    d->visited.push_back("fallback");
                }
            },
    });
    router.upsert({
        .name = "pdf_extract",
        .phase = ExtractionRoutePhase::Extract,
        .priority = 50,
        .enabled = true,
        .match = [](const MockDoc& d) { return d.mime == "application/pdf"; },
        .run =
            [](std::span<MockDoc* const> docs, MockCtx& ctx) {
                ctx.order.push_back("pdf_extract");
                for (auto* d : docs) {
                    d->visited.push_back("pdf");
                }
            },
    });
    router.upsert({
        .name = "enrich_a",
        .phase = ExtractionRoutePhase::Enrich,
        .priority = 20,
        .enabled = true,
        .match = [](const MockDoc&) { return true; },
        .run =
            [](std::span<MockDoc* const> docs, MockCtx& ctx) {
                ctx.order.push_back("enrich_a:" + std::to_string(docs.size()));
                for (auto* d : docs) {
                    d->visited.push_back("a");
                }
            },
    });
    router.upsert({
        .name = "enrich_b",
        .phase = ExtractionRoutePhase::Enrich,
        .priority = 10,
        .enabled = true,
        .match = [](const MockDoc& d) { return d.mime == "text/plain"; },
        .run =
            [](std::span<MockDoc* const> docs, MockCtx& ctx) {
                ctx.order.push_back("enrich_b:" + std::to_string(docs.size()));
                for (auto* d : docs) {
                    d->visited.push_back("b");
                }
            },
    });

    std::vector<MockDoc> batch{{.mime = "application/pdf"}, {.mime = "text/plain"}};
    MockCtx ctx;
    CHECK(router.dispatchBatch(ExtractionRoutePhase::Extract, batch, ctx) == 2);
    CHECK(batch[0].visited == std::vector<std::string>{"pdf"});
    CHECK(batch[1].visited == std::vector<std::string>{"fallback"});
    CHECK(ctx.order == std::vector<std::string>{"pdf_extract", "fallback_extract"});

    ctx.order.clear();
    CHECK(router.dispatchBatch(ExtractionRoutePhase::Enrich, batch, ctx) == 2);
    CHECK(ctx.order == std::vector<std::string>{"enrich_a:2", "enrich_b:1"});

    // Runtime disable + replace + remove
    CHECK(router.setEnabled("enrich_a", false));
    CHECK_FALSE(router.isEnabled("enrich_a"));
    router.upsert({
        .name = "enrich_b",
        .phase = ExtractionRoutePhase::Enrich,
        .priority = 10,
        .enabled = true,
        .match = [](const MockDoc&) { return true; },
        .run = [](std::span<MockDoc* const> docs,
                  MockCtx& c) { c.order.push_back("enrich_b_v2:" + std::to_string(docs.size())); },
    });
    ctx.order.clear();
    CHECK(router.dispatchBatch(ExtractionRoutePhase::Enrich, batch, ctx) == 1);
    CHECK(ctx.order == std::vector<std::string>{"enrich_b_v2:2"});

    CHECK(router.remove("enrich_b"));
    CHECK_FALSE(router.hasRoute("enrich_b"));
}

TEST_CASE("PostIngestQueue exposes modifiable default enrichment routes via router()",
          "[daemon][post-ingest][router][catch2]") {
    WorkCoordinator coordinator;
    PostIngestQueue queue(nullptr, nullptr, {}, nullptr, nullptr, &coordinator, nullptr, 16);

    const auto names = queue.router().routeNames(ExtractionRoutePhase::Enrich);
    CHECK(names == std::vector<std::string>{"embed", "kg", "entity", "title"});

    queue.setKnowledgeGraphEnabled(false);
    CHECK_FALSE(queue.router().isEnabled("kg"));
    queue.setKnowledgeGraphEnabled(true);
    CHECK(queue.router().isEnabled("kg"));

    std::size_t customHits = 0;
    queue.router().upsert({
        .name = "custom_plugin",
        .phase = ExtractionRoutePhase::Enrich,
        .priority = 100,
        .enabled = true,
        .match =
            [](const PostIngestQueue::PreparedMetadataEntry& e) { return e.extension == ".bin"; },
        .run = [&](std::span<PostIngestQueue::PreparedMetadataEntry* const> matched,
                   PostIngestQueue::DispatchBatchContext&) { customHits += matched.size(); },
    });

    PostIngestQueue::PreparedMetadataEntry entry;
    entry.documentId = 42;
    entry.hash = "deadbeef";
    entry.extension = ".bin";
    entry.shouldDispatchKg = false;
    entry.shouldDispatchEntity = false;
    entry.shouldDispatchTitle = false;
    entry.shouldDispatchEmbed = false;

    queue.testing_dispatchNonEmbeddingStages(entry);
    CHECK(customHits == 1);
}
