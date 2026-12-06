// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include "embed_job_chunk_planner.h"

#include <algorithm>
#include <cctype>
#include <exception>
#include <iterator>
#include <utility>

#include <yams/core/assert.hpp>
#include <yams/vector/document_chunker.h>
#include <yams/vector/vector_database.h>

namespace yams::daemon::embed {

namespace {

constexpr std::size_t kPreviewMaxBytes = 1000;

std::string makePreview(const std::string& text) {
    return text.size() <= kPreviewMaxBytes ? text : text.substr(0, kPreviewMaxBytes);
}

bool looksLikeHeading(const std::string& text) {
    if (text.empty()) {
        return false;
    }
    std::size_t lineEnd = text.find('\n');
    if (lineEnd == std::string::npos) {
        lineEnd = text.size();
    }
    std::string firstLine = text.substr(0, lineEnd);
    firstLine.erase(firstLine.begin(),
                    std::find_if(firstLine.begin(), firstLine.end(),
                                 [](unsigned char ch) { return !std::isspace(ch); }));
    firstLine.erase(std::find_if(firstLine.rbegin(), firstLine.rend(),
                                 [](unsigned char ch) { return !std::isspace(ch); })
                        .base(),
                    firstLine.end());
    if (firstLine.empty()) {
        return false;
    }
    if (firstLine.rfind("#", 0) == 0 || firstLine.rfind("##", 0) == 0) {
        return true;
    }
    if (firstLine.size() <= 120 && firstLine.back() == ':') {
        return true;
    }
    int alpha = 0;
    int upper = 0;
    for (unsigned char ch : firstLine) {
        if (std::isalpha(ch)) {
            ++alpha;
            if (std::isupper(ch)) {
                ++upper;
            }
        }
    }
    return alpha >= 6 && upper >= (alpha * 8) / 10;
}

} // namespace

ChunkPlanOutcome
EmbedJobChunkPlanner::plan(std::span<EmbedJobDocument> docsToEmbed,
                           std::span<InternalEventBus::EmbedPreparedDoc* const> preparedDocs,
                           const ConfigResolver::EmbeddingChunkingPolicy& chunkPolicy,
                           const ConfigResolver::EmbeddingSelectionPolicy& selectionPolicy,
                           const std::function<ChunkPlanAbortReason()>& checkAbort) {
    YAMS_PRECONDITION(preparedDocs.size() == docsToEmbed.size(),
                      "preparedDocs must be parallel to docsToEmbed");

    ChunkPlanOutcome outcome;
    if (docsToEmbed.empty()) {
        return outcome;
    }

    outcome.docPreviews.resize(docsToEmbed.size());

    // Pre-fill previews + chunks from prepared payload when available.
    // Move chunk fields out and immediately release each prepared doc's chunk vector so large
    // post-ingest payloads do not retain two copies before planning completes.
    for (std::size_t docIdx = 0; docIdx < docsToEmbed.size(); ++docIdx) {
        auto* pd = preparedDocs[docIdx];
        if (!pd) {
            continue;
        }
        if (!pd->chunks.empty()) {
            outcome.docPreviews[docIdx] = makePreview(pd->chunks.front().content);
        } else {
            outcome.docPreviews[docIdx].clear();
        }

        for (auto& c : pd->chunks) {
            outcome.totalChunkChars += static_cast<std::uint64_t>(c.content.size());
            outcome.allChunks.push_back({docIdx, std::move(c.chunkId), std::move(c.content),
                                         c.startOffset, c.endOffset, true});
        }
        decltype(pd->chunks){}.swap(pd->chunks);
    }

    const bool needChunker =
        std::any_of(preparedDocs.begin(), preparedDocs.end(),
                    [](const InternalEventBus::EmbedPreparedDoc* pd) { return pd == nullptr; });

    struct ChunkBuildResult {
        std::uint64_t docChars{0};
        std::uint64_t chunkChars{0};
        std::string preview;
        std::vector<PlannedChunk> chunks;
        std::exception_ptr error;
    };

    std::vector<ChunkBuildResult> chunkResults(docsToEmbed.size());
    ChunkPlanAbortReason abortReason = ChunkPlanAbortReason::None;

    auto buildChunksForDoc = [&](std::size_t docIdx) {
        if (preparedDocs[docIdx] != nullptr) {
            return;
        }
        if (checkAbort) {
            const auto reason = checkAbort();
            if (reason != ChunkPlanAbortReason::None) {
                abortReason = reason;
                return;
            }
        }

        auto& result = chunkResults[docIdx];
        const auto& doc = docsToEmbed[docIdx];
        result.docChars = static_cast<std::uint64_t>(doc.text.size());
        result.preview = makePreview(doc.text);

        if (!needChunker) {
            return;
        }

        auto localChunker =
            yams::vector::createChunker(chunkPolicy.strategy, chunkPolicy.config, nullptr);
        if (!localChunker) {
            return;
        }

        auto chunks = localChunker->chunkDocument(doc.text, doc.hash);
        if (chunks.empty()) {
            result.chunks.push_back({docIdx, yams::vector::utils::generateChunkId(doc.hash, 0),
                                     doc.text, 0, doc.text.size(), false});
            result.chunkChars += static_cast<std::uint64_t>(doc.text.size());
            return;
        }

        result.chunks.reserve(chunks.size());
        for (std::size_t i = 0; i < chunks.size(); ++i) {
            auto& c = chunks[i];
            std::string chunkId = c.chunk_id.empty()
                                      ? yams::vector::utils::generateChunkId(doc.hash, i)
                                      : std::move(c.chunk_id);
            result.chunkChars += static_cast<std::uint64_t>(c.content.size());
            result.chunks.push_back({docIdx, std::move(chunkId), std::move(c.content),
                                     c.start_offset, c.end_offset, false});
        }
    };

    for (std::size_t docIdx = 0; docIdx < docsToEmbed.size(); ++docIdx) {
        try {
            buildChunksForDoc(docIdx);
        } catch (...) {
            chunkResults[docIdx].error = std::current_exception();
        }
        if (abortReason != ChunkPlanAbortReason::None) {
            break;
        }
    }

    for (std::size_t docIdx = 0; docIdx < docsToEmbed.size(); ++docIdx) {
        if (chunkResults[docIdx].error) {
            std::rethrow_exception(chunkResults[docIdx].error);
        }
    }

    if (abortReason != ChunkPlanAbortReason::None) {
        outcome.aborted = true;
        outcome.cancelled = (abortReason == ChunkPlanAbortReason::Cancelled);
        return outcome;
    }

    for (std::size_t docIdx = 0; docIdx < docsToEmbed.size(); ++docIdx) {
        if (preparedDocs[docIdx] != nullptr) {
            continue;
        }
        auto& result = chunkResults[docIdx];
        outcome.totalDocChars += result.docChars;
        outcome.docPreviews[docIdx] = std::move(result.preview);
        outcome.totalChunkChars += result.chunkChars;
        outcome.allChunks.insert(outcome.allChunks.end(),
                                 std::make_move_iterator(result.chunks.begin()),
                                 std::make_move_iterator(result.chunks.end()));
        // Release raw document text once chunked to cap peak host RSS during inference.
        std::string{}.swap(docsToEmbed[docIdx].text);
    }

    outcome.preSelectionChunkCount = outcome.allChunks.size();

    if (selectionPolicy.mode == ConfigResolver::EmbeddingSelectionPolicy::Mode::Full ||
        outcome.allChunks.empty()) {
        return outcome;
    }

    std::vector<std::vector<std::size_t>> perDocChunkIdx(docsToEmbed.size());
    for (std::size_t idx = 0; idx < outcome.allChunks.size(); ++idx) {
        const auto docIdx = outcome.allChunks[idx].docIdx;
        if (docIdx >= perDocChunkIdx.size()) {
            continue;
        }
        if (outcome.allChunks[idx].prepared || preparedDocs[docIdx] != nullptr) {
            continue;
        }
        perDocChunkIdx[docIdx].push_back(idx);
    }

    std::vector<PlannedChunk> selectedChunks;
    selectedChunks.reserve(outcome.allChunks.size());
    std::size_t droppedChunks = 0;
    std::uint64_t totalSelectedChars = 0;

    // Keep prepared chunks untouched in their original contiguous per-doc order.
    for (const auto& c : outcome.allChunks) {
        if (c.prepared) {
            totalSelectedChars += static_cast<std::uint64_t>(c.content.size());
            selectedChunks.push_back(c);
        }
    }

    struct SelectionResult {
        std::vector<PlannedChunk> chunks;
        std::size_t droppedChunks{0};
        std::uint64_t selectedChars{0};
        std::exception_ptr error;
    };

    std::vector<SelectionResult> selectionResults(perDocChunkIdx.size());
    auto selectChunksForDoc = [&](std::size_t docIdx) {
        const auto& chunkIndexes = perDocChunkIdx[docIdx];
        if (chunkIndexes.empty()) {
            return;
        }

        auto& out = selectionResults[docIdx];
        std::size_t effectiveMaxChunks = selectionPolicy.maxChunksPerDoc;
        std::size_t effectiveMaxChars = selectionPolicy.maxCharsPerDoc;
        if (selectionPolicy.mode == ConfigResolver::EmbeddingSelectionPolicy::Mode::Adaptive) {
            const std::size_t localChunkCount = chunkIndexes.size();
            if (effectiveMaxChunks > 0) {
                effectiveMaxChunks = std::min<std::size_t>(
                    std::max<std::size_t>(effectiveMaxChunks, 4u),
                    std::max<std::size_t>(effectiveMaxChunks, 4u + (localChunkCount / 12u)));
            }
            if (effectiveMaxChars > 0) {
                effectiveMaxChars =
                    std::max<std::size_t>(effectiveMaxChars, 16000u + localChunkCount * 256u);
            }
        }

        if (selectionPolicy.strategy ==
            ConfigResolver::EmbeddingSelectionPolicy::Strategy::IntroHeadings) {
            std::size_t selectedCount = 0;
            std::size_t selectedChars = 0;
            bool pickedAny = false;

            for (std::size_t rank = 0; rank < chunkIndexes.size(); ++rank) {
                if (effectiveMaxChunks > 0 && selectedCount >= effectiveMaxChunks) {
                    break;
                }
                const auto idx = chunkIndexes[rank];
                const auto& chunk = outcome.allChunks[idx];
                if (rank != 0 && !looksLikeHeading(chunk.content)) {
                    continue;
                }
                const auto chunkSize = chunk.content.size();
                if (effectiveMaxChars > 0 && selectedChars > 0 &&
                    (selectedChars + chunkSize) > effectiveMaxChars) {
                    continue;
                }
                out.chunks.push_back(std::move(outcome.allChunks[idx]));
                pickedAny = true;
                selectedCount += 1;
                selectedChars += chunkSize;
            }

            if (!pickedAny) {
                const auto fallbackIdx = chunkIndexes.front();
                selectedChars += outcome.allChunks[fallbackIdx].content.size();
                out.chunks.push_back(std::move(outcome.allChunks[fallbackIdx]));
                selectedCount = 1;
            }
            out.selectedChars = static_cast<std::uint64_t>(selectedChars);
            out.droppedChunks = chunkIndexes.size() - selectedCount;
            return;
        }

        struct ScoredChunk {
            double score;
            std::size_t idx;
        };
        std::vector<ScoredChunk> scored;
        scored.reserve(chunkIndexes.size());

        for (std::size_t rank = 0; rank < chunkIndexes.size(); ++rank) {
            const auto idx = chunkIndexes[rank];
            const auto& chunk = outcome.allChunks[idx];
            const auto chunkSize = chunk.content.size();
            double score = 1.0 / (1.0 + static_cast<double>(rank));
            if (rank == 0) {
                score += selectionPolicy.introBoost;
            }
            if (looksLikeHeading(chunk.content)) {
                score += selectionPolicy.headingBoost;
            }
            if (chunkSize >= 200 && chunkSize <= 1600) {
                score += 0.25;
            } else if (chunkSize < 80) {
                score -= 0.15;
            }
            scored.push_back(ScoredChunk{score, idx});
        }

        std::stable_sort(
            scored.begin(), scored.end(),
            [](const ScoredChunk& a, const ScoredChunk& b) { return a.score > b.score; });

        std::size_t selectedCount = 0;
        std::size_t selectedChars = 0;
        for (const auto& item : scored) {
            if (effectiveMaxChunks > 0 && selectedCount >= effectiveMaxChunks) {
                break;
            }
            const auto chunkSize = outcome.allChunks[item.idx].content.size();
            if (effectiveMaxChars > 0 && selectedChars > 0 &&
                (selectedChars + chunkSize) > effectiveMaxChars) {
                continue;
            }
            out.chunks.push_back(std::move(outcome.allChunks[item.idx]));
            selectedCount += 1;
            selectedChars += chunkSize;
        }

        if (selectedCount == 0) {
            const auto fallbackIdx = chunkIndexes.front();
            selectedChars += outcome.allChunks[fallbackIdx].content.size();
            out.chunks.push_back(std::move(outcome.allChunks[fallbackIdx]));
            selectedCount = 1;
        }

        out.selectedChars = static_cast<std::uint64_t>(selectedChars);
        out.droppedChunks = chunkIndexes.size() - selectedCount;
    };

    for (std::size_t docIdx = 0; docIdx < perDocChunkIdx.size(); ++docIdx) {
        try {
            selectChunksForDoc(docIdx);
        } catch (...) {
            selectionResults[docIdx].error = std::current_exception();
        }
    }

    for (const auto& result : selectionResults) {
        if (result.error) {
            std::rethrow_exception(result.error);
        }
    }

    for (auto& result : selectionResults) {
        droppedChunks += result.droppedChunks;
        totalSelectedChars += result.selectedChars;
        selectedChunks.insert(selectedChunks.end(), std::make_move_iterator(result.chunks.begin()),
                              std::make_move_iterator(result.chunks.end()));
    }

    if (!selectedChunks.empty()) {
        outcome.allChunks = std::move(selectedChunks);
        outcome.totalChunkChars = totalSelectedChars;
        outcome.droppedChunks = droppedChunks;
    }
    return outcome;
}

} // namespace yams::daemon::embed
