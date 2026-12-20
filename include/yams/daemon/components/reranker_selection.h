#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace yams::daemon {

// What the adopted embedding provider can do when asked to score documents.
enum class EmbeddingRerankCapability : std::uint8_t {
    NoProvider,      // nothing adopted (yet)
    SimeonInProcess, // in-process Simeon: Simeon cosine or outer MaxSim
    Colbert,         // ONNX plugin serving a ColBERT model: ColBERT MaxSim
    CannotScore,     // plugin model with no scorer; score_documents returns unsupported
};

enum class RerankerSource : std::uint8_t {
    None,
    EmbeddingProvider, // score with the embedding provider itself
    DedicatedSimeon,   // a separate Simeon provider, for non-Simeon embeddings
};

struct RerankerChoice {
    RerankerSource source{RerankerSource::None};
    // Reported as cross_rerank_scoring_mode; names the scorer that actually runs.
    std::string scoringMode{"none"};
    // Set when the configured backend cannot be served as written; log it.
    std::string warning;
};

// The ONNX plugin builds its ColBERT session only for a ColBERT embedding model, by name
// (plugins/onnx/model_provider.cpp); this applies the same rule.
EmbeddingRerankCapability classifyEmbeddingReranker(bool providerAvailable, bool isSimeonProvider,
                                                    std::string_view embeddingModel);

// Maps search.reranker_backend (auto|simeon|colbert|onnx|none|off, case-insensitive) onto
// the scorer that can serve it. Never substitutes another scorer for onnx or colbert.
RerankerChoice chooseReranker(std::string_view configuredBackend,
                              EmbeddingRerankCapability embedding, bool simeonOuterMaxSim);

} // namespace yams::daemon
