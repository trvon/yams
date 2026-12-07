#include <yams/daemon/components/embed_preparer.h>

#include "embed_job_chunk_planner.h"

#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include <yams/crypto/hasher.h>
#include <yams/vector/document_chunker.h>
#include <yams/vector/vector_database.h>

namespace yams::daemon::embed {

std::optional<InternalEventBus::EmbedPreparedDoc>
prepareEmbedPreparedDoc(const EmbedSourceDoc& src, yams::vector::DocumentChunker& chunker,
                        const ConfigResolver::EmbeddingSelectionPolicy& selectionPolicy) {
    if (src.hash.empty() || src.extractedText.empty()) {
        return std::nullopt;
    }

    InternalEventBus::EmbedPreparedDoc doc;
    doc.hash = src.hash;
    doc.fileName = src.fileName;
    doc.filePath = src.filePath;
    doc.mimeType = src.mimeType;
    doc.sourceTextHash = crypto::SHA256Hasher::hash(std::as_bytes(std::span(src.extractedText)));

    auto chunks = chunker.chunkDocument(src.extractedText, src.hash);
    if (chunks.empty()) {
        InternalEventBus::EmbedPreparedChunk c;
        c.chunkId = yams::vector::utils::generateChunkId(src.hash, 0);
        c.content = src.extractedText;
        c.startOffset = 0;
        c.endOffset = src.extractedText.size();
        doc.chunks.push_back(std::move(c));
        return doc;
    }

    std::vector<std::string_view> chunkContents;
    chunkContents.reserve(chunks.size());
    for (const auto& c : chunks) {
        chunkContents.emplace_back(c.content);
    }

    const auto selectedIndices = selectChunkIndices(chunkContents, selectionPolicy);
    doc.chunks.reserve(selectedIndices.size());
    for (const std::size_t idx : selectedIndices) {
        auto& chunk = chunks[idx];
        InternalEventBus::EmbedPreparedChunk out;
        out.chunkId = chunk.chunk_id.empty() ? yams::vector::utils::generateChunkId(src.hash, idx)
                                             : std::move(chunk.chunk_id);
        out.content = std::move(chunk.content);
        out.startOffset = chunk.start_offset;
        out.endOffset = chunk.end_offset;
        doc.chunks.push_back(std::move(out));
    }

    return doc;
}

} // namespace yams::daemon::embed
