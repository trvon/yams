// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <catch2/catch_approx.hpp>
#include <catch2/catch_test_macros.hpp>

#include <cmath>
#include <cstddef>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "src/daemon/components/embed_job_chunk_planner.h"
#include "src/daemon/components/embed_result_flusher.h"
#include <yams/daemon/components/embed_preparer.h>
#include <yams/vector/vector_database.h>

namespace yams::daemon::embed {

namespace {

ConfigResolver::EmbeddingChunkingPolicy
fixedSizePolicy(std::size_t target = 120, std::size_t maxSz = 180, std::size_t minSz = 40) {
    ConfigResolver::EmbeddingChunkingPolicy policy;
    policy.strategy = yams::vector::ChunkingStrategy::FIXED_SIZE;
    policy.config.target_chunk_size = target;
    policy.config.max_chunk_size = maxSz;
    policy.config.min_chunk_size = minSz;
    policy.config.overlap_size = 0;
    return policy;
}

std::string makeStructuredText(char fill) {
    std::string text;
    text += "Intro paragraph with enough content to establish the opening chunk cleanly.\n";
    text += std::string(140, fill) + "\n";
    text += "# Markdown Heading Section\n" + std::string(140, static_cast<char>(fill + 1)) + "\n";
    text += "Colon Heading:\n" + std::string(140, static_cast<char>(fill + 2)) + "\n";
    text += "ALL CAPS HEADING LINE\n" + std::string(140, static_cast<char>(fill + 3)) + "\n";
    text += "Plain trailing body text " + std::string(140, static_cast<char>(fill + 4)) + "\n";
    return text;
}

void requirePerDocContiguity(const std::vector<PlannedChunk>& chunks) {
    std::unordered_set<std::size_t> finishedDocs;
    bool hasCurrent = false;
    std::size_t currentDoc = 0;
    for (const auto& chunk : chunks) {
        if (!hasCurrent) {
            hasCurrent = true;
            currentDoc = chunk.docIdx;
            continue;
        }
        if (chunk.docIdx != currentDoc) {
            CHECK_FALSE(finishedDocs.contains(chunk.docIdx));
            finishedDocs.insert(currentDoc);
            currentDoc = chunk.docIdx;
        }
    }
}

} // namespace

TEST_CASE("EmbedJobChunkPlanner moves prepared chunks and releases source payload per doc",
          "[unit][daemon][embedding][seams][catch2]") {
    InternalEventBus::EmbedPreparedDoc prepared;
    prepared.hash = "hash-prep-0";
    const std::string longFirst(1500, 'p');
    prepared.chunks.push_back({"prep-c0", longFirst, 0, 1500});
    prepared.chunks.push_back({"prep-c1", "second prepared chunk", 1500, 1521});

    std::vector<EmbedJobDocument> docs = {
        {"hash-prep-0", "", "prep.txt", "/prep.txt", "text/plain"},
    };
    const std::vector<InternalEventBus::EmbedPreparedDoc*> preparedPtrs = {&prepared};

    ConfigResolver::EmbeddingSelectionPolicy selection;
    selection.mode = ConfigResolver::EmbeddingSelectionPolicy::Mode::Budgeted;
    selection.maxChunksPerDoc = 1;

    const auto outcome = planEmbedJobChunks(docs, preparedPtrs, fixedSizePolicy(), selection);
    CHECK_FALSE(outcome.aborted);
    CHECK_FALSE(outcome.cancelled);
    REQUIRE(outcome.allChunks.size() == 2u);
    CHECK(outcome.preSelectionChunkCount == 2u);
    CHECK(outcome.droppedChunks == 0u);
    CHECK(outcome.totalDocChars == 0u);
    CHECK(outcome.totalChunkChars == 1521u);

    CHECK(outcome.allChunks[0].docIdx == 0u);
    CHECK(outcome.allChunks[0].chunkId == "prep-c0");
    CHECK(outcome.allChunks[0].content == longFirst);
    CHECK(outcome.allChunks[0].prepared);
    CHECK(outcome.allChunks[1].chunkId == "prep-c1");
    CHECK(outcome.allChunks[1].prepared);

    REQUIRE(outcome.docPreviews.size() == 1u);
    CHECK(outcome.docPreviews[0].size() == 1000u);
    CHECK(outcome.docPreviews[0] == longFirst.substr(0, 1000));

    // Prepared source chunks were moved out and released immediately to cap peak RSS.
    CHECK(prepared.chunks.empty());
    CHECK(prepared.chunks.capacity() == 0u);
}

TEST_CASE("EmbedJobChunkPlanner clears raw doc.text after chunking and preserves selection modes",
          "[unit][daemon][embedding][seams][catch2]") {
    using Mode = ConfigResolver::EmbeddingSelectionPolicy::Mode;
    using Strategy = ConfigResolver::EmbeddingSelectionPolicy::Strategy;

    const std::string body = makeStructuredText('a');
    REQUIRE(body.size() > 600u);

    SECTION("Full mode keeps all chunks and swaps doc.text empty") {
        std::vector<EmbedJobDocument> docs = {
            {"hash-full", body, "doc.md", "/doc.md", "text/markdown"},
        };
        const std::vector<InternalEventBus::EmbedPreparedDoc*> preparedPtrs = {nullptr};

        ConfigResolver::EmbeddingSelectionPolicy selection;
        selection.mode = Mode::Full;

        const auto outcome = planEmbedJobChunks(docs, preparedPtrs, fixedSizePolicy(), selection);
        CHECK_FALSE(outcome.aborted);
        CHECK(docs[0].text.empty());
        CHECK(outcome.totalDocChars == body.size());
        CHECK(outcome.allChunks.size() >= 4u);
        CHECK(outcome.preSelectionChunkCount == outcome.allChunks.size());
        CHECK(outcome.droppedChunks == 0u);
        REQUIRE(outcome.docPreviews.size() == 1u);
        CHECK(outcome.docPreviews[0] == body.substr(0, std::min<std::size_t>(1000u, body.size())));
        requirePerDocContiguity(outcome.allChunks);
    }

    SECTION("Budgeted Ranked mode caps chunks and records preSelectionChunkCount + droppedChunks") {
        std::vector<EmbedJobDocument> docs = {
            {"hash-budget", body, "doc.md", "/doc.md", "text/markdown"},
        };
        const std::vector<InternalEventBus::EmbedPreparedDoc*> preparedPtrs = {nullptr};

        ConfigResolver::EmbeddingSelectionPolicy selection;
        selection.mode = Mode::Budgeted;
        selection.strategy = Strategy::Ranked;
        selection.maxChunksPerDoc = 2;
        selection.maxCharsPerDoc = 500;

        const auto outcome = planEmbedJobChunks(docs, preparedPtrs, fixedSizePolicy(), selection);
        CHECK_FALSE(outcome.aborted);
        CHECK(docs[0].text.empty());
        CHECK(outcome.preSelectionChunkCount >= 4u);
        CHECK(outcome.allChunks.size() <= 2u);
        CHECK_FALSE(outcome.allChunks.empty());
        CHECK(outcome.droppedChunks == outcome.preSelectionChunkCount - outcome.allChunks.size());
    }

    SECTION("Budgeted IntroHeadings mode retains intro and heading chunks") {
        std::vector<EmbedJobDocument> docs = {
            {"hash-intro", body, "doc.md", "/doc.md", "text/markdown"},
        };
        const std::vector<InternalEventBus::EmbedPreparedDoc*> preparedPtrs = {nullptr};

        ConfigResolver::EmbeddingSelectionPolicy selection;
        selection.mode = Mode::Budgeted;
        selection.strategy = Strategy::IntroHeadings;
        selection.maxChunksPerDoc = 8;
        selection.maxCharsPerDoc = 4096;

        const auto outcome = planEmbedJobChunks(docs, preparedPtrs, fixedSizePolicy(), selection);
        CHECK_FALSE(outcome.aborted);
        CHECK(docs[0].text.empty());
        REQUIRE_FALSE(outcome.allChunks.empty());
        CHECK(outcome.allChunks.front().startOffset == 0u);
        CHECK(outcome.allChunks.size() <= outcome.preSelectionChunkCount);
        CHECK(outcome.droppedChunks == outcome.preSelectionChunkCount - outcome.allChunks.size());
    }

    SECTION("Adaptive mode scales chunk floor to at least 4 when available") {
        std::vector<EmbedJobDocument> docs = {
            {"hash-adapt", body, "doc.md", "/doc.md", "text/markdown"},
        };
        const std::vector<InternalEventBus::EmbedPreparedDoc*> preparedPtrs = {nullptr};

        ConfigResolver::EmbeddingSelectionPolicy selection;
        selection.mode = Mode::Adaptive;
        selection.strategy = Strategy::Ranked;
        selection.maxChunksPerDoc = 2;
        selection.maxCharsPerDoc = 500;

        const auto outcome = planEmbedJobChunks(docs, preparedPtrs, fixedSizePolicy(), selection);
        CHECK_FALSE(outcome.aborted);
        CHECK(docs[0].text.empty());
        CHECK(outcome.allChunks.size() >= 4u);
        CHECK(outcome.droppedChunks == outcome.preSelectionChunkCount - outcome.allChunks.size());
    }
}

TEST_CASE("EmbedJobChunkPlanner preserves per-docIdx contiguity across mixed multi-doc slices",
          "[unit][daemon][embedding][seams][catch2]") {
    using Mode = ConfigResolver::EmbeddingSelectionPolicy::Mode;
    using Strategy = ConfigResolver::EmbeddingSelectionPolicy::Strategy;

    for (const auto mode : {Mode::Full, Mode::Budgeted, Mode::Adaptive}) {
        for (const auto strategy : {Strategy::Ranked, Strategy::IntroHeadings}) {
            InternalEventBus::EmbedPreparedDoc prep0;
            prep0.hash = "h0";
            prep0.chunks = {{"h0-c0", "prep zero chunk a", 0, 17},
                            {"h0-c1", "prep zero chunk b", 17, 34}};

            InternalEventBus::EmbedPreparedDoc prep2;
            prep2.hash = "h2";
            prep2.chunks = {{"h2-c0", "prep two chunk a", 0, 16},
                            {"h2-c1", "prep two chunk b", 16, 32}};

            std::vector<EmbedJobDocument> docs = {
                {"h0", "", "d0.txt", "/d0.txt", "text/plain"},
                {"h1", makeStructuredText('a'), "d1.md", "/d1.md", "text/markdown"},
                {"h2", "", "d2.txt", "/d2.txt", "text/plain"},
                {"h3", makeStructuredText('f'), "d3.md", "/d3.md", "text/markdown"},
            };
            const std::vector<InternalEventBus::EmbedPreparedDoc*> preparedPtrs = {&prep0, nullptr,
                                                                                   &prep2, nullptr};

            ConfigResolver::EmbeddingSelectionPolicy selection;
            selection.mode = mode;
            selection.strategy = strategy;
            selection.maxChunksPerDoc = 2;
            selection.maxCharsPerDoc = 600;

            const auto outcome =
                planEmbedJobChunks(docs, preparedPtrs, fixedSizePolicy(), selection);
            CHECK_FALSE(outcome.aborted);
            CHECK(prep0.chunks.empty());
            CHECK(prep2.chunks.empty());
            CHECK(docs[1].text.empty());
            CHECK(docs[3].text.empty());
            requirePerDocContiguity(outcome.allChunks);

            // Both prepared docs kept all 2 chunks untouched even under Budgeted/Adaptive.
            std::size_t prep0Count = 0;
            std::size_t prep2Count = 0;
            for (const auto& c : outcome.allChunks) {
                if (c.docIdx == 0u) {
                    ++prep0Count;
                    CHECK(c.prepared);
                } else if (c.docIdx == 2u) {
                    ++prep2Count;
                    CHECK(c.prepared);
                } else {
                    CHECK_FALSE(c.prepared);
                }
            }
            CHECK(prep0Count == 2u);
            CHECK(prep2Count == 2u);
        }
    }
}

TEST_CASE("EmbedJobChunkPlanner honors abort predicate mid-chunking for cancel and shutdown",
          "[unit][daemon][embedding][seams][catch2]") {
    const std::string textA = makeStructuredText('a');
    const std::string textB = makeStructuredText('g');

    SECTION("Cancelled on second unprepared document") {
        std::vector<EmbedJobDocument> docs = {
            {"h-a", textA, "a.txt", "/a.txt", "text/plain"},
            {"h-b", textB, "b.txt", "/b.txt", "text/plain"},
        };
        const std::vector<InternalEventBus::EmbedPreparedDoc*> preparedPtrs = {nullptr, nullptr};
        int checks = 0;

        const auto outcome = planEmbedJobChunks(
            docs, preparedPtrs, fixedSizePolicy(), {}, [&]() -> ChunkPlanAbortReason {
                ++checks;
                return checks >= 2 ? ChunkPlanAbortReason::Cancelled : ChunkPlanAbortReason::None;
            });

        CHECK(outcome.aborted);
        CHECK(outcome.cancelled);
        CHECK(checks == 2);
        // Raw text is not swapped out on abort.
        CHECK(docs[0].text == textA);
        CHECK(docs[1].text == textB);
    }

    SECTION("Shutdown on first unprepared document") {
        std::vector<EmbedJobDocument> docs = {
            {"h-a", textA, "a.txt", "/a.txt", "text/plain"},
            {"h-b", textB, "b.txt", "/b.txt", "text/plain"},
        };
        const std::vector<InternalEventBus::EmbedPreparedDoc*> preparedPtrs = {nullptr, nullptr};
        int checks = 0;

        const auto outcome = planEmbedJobChunks(docs, preparedPtrs, fixedSizePolicy(), {},
                                                [&]() -> ChunkPlanAbortReason {
                                                    ++checks;
                                                    return ChunkPlanAbortReason::Shutdown;
                                                });

        CHECK(outcome.aborted);
        CHECK_FALSE(outcome.cancelled);
        CHECK(checks == 1);
        CHECK(docs[0].text == textA);
    }
}

TEST_CASE("EmbedResultFlusher triggers threshold flushes and emits L2-normalized document records",
          "[unit][daemon][embedding][seams][catch2]") {
    std::vector<std::vector<yams::vector::VectorRecord>> batches;
    EmbedResultFlusherConfig cfg;
    cfg.insertChunkSize = 2;
    cfg.embeddingSpaceIdentity = "space-v1:model-x";
    cfg.embeddingProviderVersion = "prov-2.0";

    std::vector<EmbedResultDocMeta> docs = {
        {"doc-hash-0", "alpha.txt", "/dir/alpha.txt", "text/plain"},
    };
    std::vector<std::string> previews = {"alpha preview text"};

    EmbedResultFlusher flusher(
        cfg, std::move(docs), std::move(previews),
        [&](const std::vector<yams::vector::VectorRecord>& batch) -> Result<void> {
            batches.push_back(batch);
            return Result<void>();
        });

    REQUIRE(flusher.appendChunkEmbedding({0, "c0", "chunk zero", 0, 10, {3.0f, 0.0f}}).has_value());
    CHECK(batches.empty());
    CHECK(flusher.pendingBufferSize() == 1u);
    CHECK(flusher.insertedChunkRecords() == 0u);

    // Reaching insertChunkSize == 2 flushes automatically.
    REQUIRE(flusher.appendChunkEmbedding({0, "c1", "chunk one", 10, 19, {0.0f, 4.0f}}).has_value());
    REQUIRE(batches.size() == 1u);
    REQUIRE(batches[0].size() == 2u);
    CHECK(flusher.pendingBufferSize() == 0u);
    CHECK(flusher.insertedChunkRecords() == 2u);
    CHECK(flusher.insertedDocRecords() == 0u);

    const auto& c0 = batches[0][0];
    CHECK(c0.document_hash == "doc-hash-0");
    CHECK(c0.chunk_id == "c0");
    CHECK(c0.model_id == "space-v1:model-x");
    CHECK(c0.model_version == "prov-2.0");
    CHECK(c0.embedding_dim == 2u);
    CHECK(c0.content == "chunk zero");
    CHECK(c0.start_offset == 0u);
    CHECK(c0.end_offset == 10u);
    CHECK(c0.level == yams::vector::EmbeddingLevel::CHUNK);
    CHECK(c0.metadata.at("name") == "alpha.txt");
    CHECK(c0.metadata.at("mime_type") == "text/plain");
    CHECK(c0.metadata.at("path") == "/dir/alpha.txt");

    std::vector<std::pair<std::string, std::string>> semanticSources;
    REQUIRE(flusher.finalizeDocuments(semanticSources).has_value());

    REQUIRE(batches.size() == 2u);
    REQUIRE(batches[1].size() == 1u);
    CHECK(flusher.insertedChunkRecords() == 2u);
    CHECK(flusher.insertedDocRecords() == 1u);
    CHECK(flusher.isDocumentInserted(0));
    CHECK_FALSE(flusher.isDocumentFailed(0));
    CHECK(flusher.succeededDocumentHashes() == std::vector<std::string>{"doc-hash-0"});
    REQUIRE(semanticSources.size() == 1u);
    CHECK(semanticSources[0] ==
          std::pair<std::string, std::string>{"doc-hash-0", "/dir/alpha.txt"});

    const auto& docRec = batches[1][0];
    CHECK(docRec.document_hash == "doc-hash-0");
    CHECK(docRec.chunk_id == yams::vector::utils::generateChunkId("doc-hash-0", 999999));
    CHECK(docRec.level == yams::vector::EmbeddingLevel::DOCUMENT);
    CHECK(docRec.content == "alpha preview text");
    CHECK(docRec.model_id == "space-v1:model-x");
    CHECK(docRec.model_version == "prov-2.0");
    CHECK(docRec.source_chunk_ids == std::vector<std::string>{"c0", "c1"});
    REQUIRE(docRec.embedding.size() == 2u);
    CHECK(docRec.embedding[0] == Catch::Approx(0.6f).margin(1e-5f));
    CHECK(docRec.embedding[1] == Catch::Approx(0.8f).margin(1e-5f));
}

TEST_CASE("EmbedResultFlusher rollbackDocument drops buffered records, adjusts counts, and is "
          "idempotent without issuing VDB deletes",
          "[unit][daemon][embedding][seams][catch2]") {
    std::vector<std::vector<yams::vector::VectorRecord>> batches;
    EmbedResultFlusherConfig cfg;
    cfg.insertChunkSize = 2;
    cfg.embeddingSpaceIdentity = "space-v1";
    cfg.embeddingProviderVersion = "v1";

    std::vector<EmbedResultDocMeta> docs = {
        {"hash-doc-0", "zero.txt", "/zero.txt", "text/plain"},
        {"hash-doc-1", "one.txt", "/one.txt", "text/plain"},
    };
    std::vector<std::string> previews = {"preview zero", "preview one"};

    EmbedResultFlusher flusher(
        cfg, std::move(docs), std::move(previews),
        [&](const std::vector<yams::vector::VectorRecord>& batch) -> Result<void> {
            batches.push_back(batch);
            return Result<void>();
        });

    // Flush 2 chunks for doc 0 so persistedRecordCounts tracks 2 persisted chunk records.
    REQUIRE(flusher.appendChunkEmbedding({0, "d0-c0", "a", 0, 1, {1.0f, 0.0f}}).has_value());
    REQUIRE(flusher.appendChunkEmbedding({0, "d0-c1", "b", 1, 2, {1.0f, 0.0f}}).has_value());
    REQUIRE(batches.size() == 1u);
    CHECK(flusher.insertedChunkRecords() == 2u);

    // Buffer 1 more chunk for doc 0 (not yet flushed), then roll back doc 0.
    REQUIRE(flusher.appendChunkEmbedding({0, "d0-c2", "c", 2, 3, {1.0f, 0.0f}}).has_value());
    CHECK(flusher.pendingBufferSize() == 1u);

    // Also verify rollback drops only doc 0's buffered record when mixed with doc 1.
    // Re-set up a clean mixed buffer by rolling back after adding doc 1? With insertChunkSize == 2,
    // adding doc 1 would flush first; instead test rollback right here while doc 0 has 1 buffered +
    // 2 persisted, then add doc 1.
    const auto firstRollback = flusher.rollbackDocument(0);
    CHECK(firstRollback.newlyFailed);
    CHECK(firstRollback.docHash == "hash-doc-0");
    CHECK(flusher.isDocumentFailed(0));
    CHECK(flusher.pendingBufferSize() == 0u);
    CHECK(flusher.insertedChunkRecords() == 0u);
    CHECK(batches.size() == 1u); // No extra sink call; generation-fence rollback does not delete.

    // Second rollback is strictly idempotent.
    const auto secondRollback = flusher.rollbackDocument(0);
    CHECK_FALSE(secondRollback.newlyFailed);
    CHECK(secondRollback.docHash == "hash-doc-0");
    CHECK(flusher.insertedChunkRecords() == 0u);

    // Further chunk appends for a rolled-back doc are ignored.
    REQUIRE(flusher.appendChunkEmbedding({0, "d0-c3", "d", 3, 4, {1.0f, 0.0f}}).has_value());
    CHECK(flusher.pendingBufferSize() == 0u);

    // Doc 1 still succeeds and emits its chunk + document records cleanly.
    REQUIRE(flusher.appendChunkEmbedding({1, "d1-c0", "hello", 0, 5, {0.0f, 2.0f}}).has_value());
    CHECK(flusher.pendingBufferSize() == 1u);

    std::vector<std::pair<std::string, std::string>> semanticSources;
    REQUIRE(flusher.finalizeDocuments(semanticSources).has_value());
    CHECK(flusher.insertedChunkRecords() == 1u);
    CHECK(flusher.insertedDocRecords() == 1u);
    CHECK_FALSE(flusher.isDocumentInserted(0));
    CHECK(flusher.isDocumentInserted(1));
    CHECK(flusher.succeededDocumentHashes() == std::vector<std::string>{"hash-doc-1"});
    REQUIRE(semanticSources.size() == 1u);
    CHECK(semanticSources[0].first == "hash-doc-1");
}

TEST_CASE("EmbedResultFlusher rollbackDocument preserves sibling doc buffered records",
          "[unit][daemon][embedding][seams][catch2]") {
    std::vector<std::vector<yams::vector::VectorRecord>> batches;
    EmbedResultFlusherConfig cfg;
    cfg.insertChunkSize = 8;
    cfg.embeddingSpaceIdentity = "space-v1";
    cfg.embeddingProviderVersion = "v1";

    EmbedResultFlusher flusher(
        cfg, {{"h0", "a.txt", "/a.txt", "text/plain"}, {"h1", "b.txt", "/b.txt", "text/plain"}},
        {"prev0", "prev1"},
        [&](const std::vector<yams::vector::VectorRecord>& batch) -> Result<void> {
            batches.push_back(batch);
            return Result<void>();
        });

    REQUIRE(flusher.appendChunkEmbedding({0, "c0", "t0", 0, 2, {1.0f}}).has_value());
    REQUIRE(flusher.appendChunkEmbedding({1, "c1", "t1", 0, 2, {2.0f}}).has_value());
    REQUIRE(flusher.appendChunkEmbedding({0, "c2", "t2", 2, 4, {3.0f}}).has_value());
    CHECK(flusher.pendingBufferSize() == 3u);

    const auto rb = flusher.rollbackDocument(0);
    CHECK(rb.newlyFailed);
    CHECK(flusher.pendingBufferSize() == 1u);

    std::vector<std::pair<std::string, std::string>> semanticSources;
    REQUIRE(flusher.finalizeDocuments(semanticSources).has_value());
    CHECK(flusher.insertedChunkRecords() == 1u);
    CHECK(flusher.insertedDocRecords() == 1u);
    REQUIRE(batches.size() == 2u);
    REQUIRE(batches[0].size() == 1u);
    CHECK(batches[0][0].document_hash == "h1");
    CHECK(batches[0][0].chunk_id == "c1");
}

TEST_CASE("EmbedResultFlusher flush failure propagates error without corrupting counters",
          "[unit][daemon][embedding][seams][catch2]") {
    bool failSink = true;
    int sinkCalls = 0;

    EmbedResultFlusherConfig cfg;
    cfg.insertChunkSize = 2;
    cfg.embeddingSpaceIdentity = "space-v1";
    cfg.embeddingProviderVersion = "v1";

    EmbedResultFlusher flusher(cfg, {{"h0", "a.txt", "/a.txt", "text/plain"}}, {"prev0"},
                               [&](const std::vector<yams::vector::VectorRecord>&) -> Result<void> {
                                   ++sinkCalls;
                                   if (failSink) {
                                       return Error{ErrorCode::DatabaseError, "disk full"};
                                   }
                                   return Result<void>();
                               });

    REQUIRE(flusher.appendChunkEmbedding({0, "c0", "t0", 0, 2, {1.0f, 0.0f}}).has_value());
    auto res = flusher.appendChunkEmbedding({0, "c1", "t1", 2, 4, {0.0f, 1.0f}});
    REQUIRE_FALSE(res.has_value());
    CHECK(res.error().code == ErrorCode::DatabaseError);
    CHECK(res.error().message == "disk full");
    CHECK(sinkCalls == 1);
    CHECK(flusher.insertedChunkRecords() == 0u);
    CHECK(flusher.insertedDocRecords() == 0u);
    CHECK(flusher.pendingBufferSize() == 2u);

    // Once sink recovers, explicit flush succeeds cleanly without losing the pending batch.
    failSink = false;
    REQUIRE(flusher.flush().has_value());
    CHECK(flusher.insertedChunkRecords() == 2u);
    CHECK(flusher.pendingBufferSize() == 0u);

    // Fail again during document-level flush in finalizeDocuments.
    failSink = true;
    std::vector<std::pair<std::string, std::string>> semanticSources;
    auto finalizeRes = flusher.finalizeDocuments(semanticSources);
    REQUIRE_FALSE(finalizeRes.has_value());
    CHECK(finalizeRes.error().message == "disk full");
    CHECK(flusher.insertedChunkRecords() == 2u);
    CHECK(flusher.insertedDocRecords() == 0u);
    CHECK(flusher.pendingBufferSize() == 1u);
    CHECK_FALSE(flusher.isDocumentInserted(0));
    CHECK(flusher.succeededDocumentHashes().empty());

    // Once sink recovers, flushing persists the buffered document record and marks it inserted.
    failSink = false;
    REQUIRE(flusher.flush().has_value());
    CHECK(flusher.insertedDocRecords() == 1u);
    CHECK(flusher.pendingBufferSize() == 0u);
    CHECK(flusher.isDocumentInserted(0));
    CHECK(flusher.succeededDocumentHashes() == std::vector<std::string>{"h0"});
}

TEST_CASE("EmbedJobChunkPlanner handles empty input slice cleanly",
          "[unit][daemon][embedding][seams][catch2]") {
    std::vector<EmbedJobDocument> docs;
    std::vector<InternalEventBus::EmbedPreparedDoc*> preparedPtrs;
    const auto outcome = planEmbedJobChunks(docs, preparedPtrs, fixedSizePolicy(), {});
    CHECK_FALSE(outcome.aborted);
    CHECK_FALSE(outcome.cancelled);
    CHECK(outcome.allChunks.empty());
    CHECK(outcome.docPreviews.empty());
    CHECK(outcome.totalDocChars == 0u);
    CHECK(outcome.totalChunkChars == 0u);
    CHECK(outcome.preSelectionChunkCount == 0u);
    CHECK(outcome.droppedChunks == 0u);
}

TEST_CASE(
    "EmbedResultFlusher clamps zero insertChunkSize to 1 and keeps zero-norm embeddings finite",
    "[unit][daemon][embedding][seams][catch2]") {
    std::vector<std::vector<yams::vector::VectorRecord>> batches;
    EmbedResultFlusherConfig cfg;
    cfg.insertChunkSize = 0;
    cfg.embeddingSpaceIdentity = "space-v1";
    cfg.embeddingProviderVersion = "v1";

    EmbedResultFlusher flusher(
        cfg, {{"h-zero", "z.txt", "/z.txt", "text/plain"}}, {"zero preview"},
        [&](const std::vector<yams::vector::VectorRecord>& batch) -> Result<void> {
            batches.push_back(batch);
            return Result<void>();
        });

    CHECK(flusher.insertChunkSize() == 1u);
    REQUIRE(flusher.appendChunkEmbedding({0, "z0", "text", 0, 4, {0.0f, 0.0f}}).has_value());
    REQUIRE(batches.size() == 1u);
    CHECK(flusher.insertedChunkRecords() == 1u);
    CHECK(flusher.pendingBufferSize() == 0u);

    std::vector<std::pair<std::string, std::string>> semanticSources;
    REQUIRE(flusher.finalizeDocuments(semanticSources).has_value());
    REQUIRE(batches.size() == 2u);
    REQUIRE(batches[1].size() == 1u);
    const auto& docRec = batches[1][0];
    REQUIRE(docRec.embedding.size() == 2u);
    for (float v : docRec.embedding) {
        CHECK(std::isfinite(v));
        CHECK(v == 0.0f);
    }
    CHECK(flusher.isDocumentInserted(0));
}

TEST_CASE("prepareEmbedPreparedDoc and EmbedJobChunkPlanner select identical chunks across "
          "policies",
          "[unit][daemon][embedding][seams][catch2]") {
    using Mode = ConfigResolver::EmbeddingSelectionPolicy::Mode;
    using Strategy = ConfigResolver::EmbeddingSelectionPolicy::Strategy;

    const std::string body = makeStructuredText('a');
    const auto chunkPolicy = fixedSizePolicy();
    auto chunker = yams::vector::createChunker(chunkPolicy.strategy, chunkPolicy.config, nullptr);
    REQUIRE(chunker != nullptr);

    for (const auto mode : {Mode::Full, Mode::Budgeted, Mode::Adaptive}) {
        for (const auto strategy : {Strategy::Ranked, Strategy::IntroHeadings}) {
            DYNAMIC_SECTION("mode=" << static_cast<int>(mode)
                                    << " strategy=" << static_cast<int>(strategy)) {
                ConfigResolver::EmbeddingSelectionPolicy selection;
                selection.mode = mode;
                selection.strategy = strategy;
                selection.maxChunksPerDoc = 2;
                selection.maxCharsPerDoc = 500;
                selection.introBoost = 0.35;
                selection.headingBoost = 0.25;

                EmbedSourceDoc src{"hash-parity", body, "doc.md", "/doc.md", "text/markdown"};
                auto prepared = prepareEmbedPreparedDoc(src, *chunker, selection);
                REQUIRE(prepared.has_value());

                std::vector<EmbedJobDocument> docs = {
                    {"hash-parity", body, "doc.md", "/doc.md", "text/markdown"},
                };
                const std::vector<InternalEventBus::EmbedPreparedDoc*> preparedPtrs = {nullptr};
                const auto planned = planEmbedJobChunks(docs, preparedPtrs, chunkPolicy, selection);

                CHECK_FALSE(planned.aborted);
                REQUIRE(prepared->chunks.size() == planned.allChunks.size());
                for (std::size_t i = 0; i < prepared->chunks.size(); ++i) {
                    CHECK(prepared->chunks[i].chunkId == planned.allChunks[i].chunkId);
                    CHECK(prepared->chunks[i].content == planned.allChunks[i].content);
                    CHECK(prepared->chunks[i].startOffset == planned.allChunks[i].startOffset);
                    CHECK(prepared->chunks[i].endOffset == planned.allChunks[i].endOffset);
                }
            }
        }
    }
}

TEST_CASE("selectChunkIndices handles boundary inputs and budgets",
          "[unit][daemon][embedding][seams][catch2]") {
    using Mode = ConfigResolver::EmbeddingSelectionPolicy::Mode;
    using Strategy = ConfigResolver::EmbeddingSelectionPolicy::Strategy;

    SECTION("Empty span returns empty across modes") {
        std::vector<std::string_view> empty;
        for (const auto mode : {Mode::Full, Mode::Budgeted, Mode::Adaptive}) {
            ConfigResolver::EmbeddingSelectionPolicy policy;
            policy.mode = mode;
            CHECK(selectChunkIndices(empty, policy).empty());
        }
    }

    SECTION("Single chunk always returns index 0") {
        const std::vector<std::string_view> single{"only chunk"};
        for (const auto mode : {Mode::Full, Mode::Budgeted, Mode::Adaptive}) {
            for (const auto strategy : {Strategy::Ranked, Strategy::IntroHeadings}) {
                ConfigResolver::EmbeddingSelectionPolicy policy;
                policy.mode = mode;
                policy.strategy = strategy;
                policy.maxChunksPerDoc = 1;
                policy.maxCharsPerDoc = 100;
                CHECK(selectChunkIndices(single, policy) == std::vector<std::size_t>{0u});
            }
        }
    }

    SECTION("Zero maxChunksPerDoc and zero maxCharsPerDoc leave those budgets unbounded") {
        const std::vector<std::string_view> chunks{
            "intro paragraph",
            "# Heading One\nbody",
            "plain body chunk",
            "Colon Heading:\nmore body",
        };
        ConfigResolver::EmbeddingSelectionPolicy unboundedChunks;
        unboundedChunks.mode = Mode::Budgeted;
        unboundedChunks.strategy = Strategy::IntroHeadings;
        unboundedChunks.maxChunksPerDoc = 0;
        unboundedChunks.maxCharsPerDoc = 4096;
        CHECK(selectChunkIndices(chunks, unboundedChunks) == std::vector<std::size_t>{0u, 1u, 3u});

        ConfigResolver::EmbeddingSelectionPolicy unboundedChars;
        unboundedChars.mode = Mode::Budgeted;
        unboundedChars.strategy = Strategy::Ranked;
        unboundedChars.maxChunksPerDoc = 2;
        unboundedChars.maxCharsPerDoc = 0;
        CHECK(selectChunkIndices(chunks, unboundedChars).size() == 2u);
    }

    SECTION("Oversized first chunk exceeding maxCharsPerDoc still keeps index 0") {
        const std::string hugeIntro(500, 'x');
        const std::vector<std::string_view> chunks{
            hugeIntro,
            "# Heading Two\nshort",
            "tail chunk",
        };
        for (const auto strategy : {Strategy::Ranked, Strategy::IntroHeadings}) {
            ConfigResolver::EmbeddingSelectionPolicy policy;
            policy.mode = Mode::Budgeted;
            policy.strategy = strategy;
            policy.maxChunksPerDoc = 3;
            policy.maxCharsPerDoc = 100;
            policy.introBoost = 10.0;
            CHECK(selectChunkIndices(chunks, policy) == std::vector<std::size_t>{0u});
        }
    }
}

} // namespace yams::daemon::embed
