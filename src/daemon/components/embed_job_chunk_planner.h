// Copyright (c) 2025 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/components/InternalEventBus.h>

namespace yams::daemon::embed {

/// Document payload gathered for one slice of an embedding job.
/// Raw `text` is released (swapped with an empty string) once unprepared chunking succeeds
/// so peak host RSS stays bounded during inference.
struct EmbedJobDocument {
    std::string hash;
    std::string text;
    std::string fileName;
    std::string filePath;
    std::string mimeType;
};

/// Single chunk scheduled for inference inside one slice.
/// Invariant: all chunks belonging to the same `docIdx` occupy a single contiguous run in
/// `ChunkPlanOutcome::allChunks` (required by `advancePastDocumentChunks`).
struct PlannedChunk {
    std::size_t docIdx{0};
    std::string chunkId;
    std::string content;
    std::size_t startOffset{0};
    std::size_t endOffset{0};
    bool prepared{false};
};

enum class ChunkPlanAbortReason {
    None,
    Cancelled,
    Shutdown,
};

struct ChunkPlanOutcome {
    bool aborted{false};
    bool cancelled{false};
    std::vector<PlannedChunk> allChunks;
    std::vector<std::string> docPreviews;
    std::uint64_t totalDocChars{0};
    std::uint64_t totalChunkChars{0};
    std::size_t preSelectionChunkCount{0};
    std::size_t droppedChunks{0};
};

/// Select chunk indices (0-based into `chunkContents`) according to `selectionPolicy`.
///
/// - `Mode::Full`: returns all indices `[0, chunkContents.size())` in original order.
/// - `Strategy::IntroHeadings`: returns intro (index 0) and heading chunks in original order.
/// - `Strategy::Ranked`: scores chunks and returns selected indices in descending score order.
///
/// Returns empty iff `chunkContents` is empty; otherwise always selects at least index `0`.
[[nodiscard]] std::vector<std::size_t>
selectChunkIndices(std::span<const std::string_view> chunkContents,
                   const ConfigResolver::EmbeddingSelectionPolicy& selectionPolicy);

/// Stateless, synchronous, lock-free per-slice chunking and chunk-selection planner for
/// `EmbeddingService::processEmbedJob`. Has zero daemon, DB, monitor, or ledger dependencies.
class EmbedJobChunkPlanner {
public:
    /// Plan chunks for one gathered slice.
    ///
    /// - `docsToEmbed`: mutable slice; unprepared docs have their `text` swapped out after
    ///   chunking succeeds to cap peak RSS.
    /// - `preparedDocs`: mutable pointers parallel to `docsToEmbed` (`nullptr` when unprepared).
    ///   Prepared chunks are moved out into `ChunkPlanOutcome::allChunks` and each doc's chunk
    ///   vector is swapped empty immediately to avoid retaining two payload copies.
    /// - `checkAbort`: optional predicate invoked before chunking each unprepared doc.
    [[nodiscard]] static ChunkPlanOutcome
    plan(std::span<EmbedJobDocument> docsToEmbed,
         std::span<InternalEventBus::EmbedPreparedDoc* const> preparedDocs,
         const ConfigResolver::EmbeddingChunkingPolicy& chunkPolicy,
         const ConfigResolver::EmbeddingSelectionPolicy& selectionPolicy,
         const std::function<ChunkPlanAbortReason()>& checkAbort = {});
};

/// Convenience entry point forwarding to `EmbedJobChunkPlanner::plan`.
[[nodiscard]] inline ChunkPlanOutcome
planEmbedJobChunks(std::span<EmbedJobDocument> docsToEmbed,
                   std::span<InternalEventBus::EmbedPreparedDoc* const> preparedDocs,
                   const ConfigResolver::EmbeddingChunkingPolicy& chunkPolicy,
                   const ConfigResolver::EmbeddingSelectionPolicy& selectionPolicy,
                   const std::function<ChunkPlanAbortReason()>& checkAbort = {}) {
    return EmbedJobChunkPlanner::plan(docsToEmbed, preparedDocs, chunkPolicy, selectionPolicy,
                                      checkAbort);
}

} // namespace yams::daemon::embed
