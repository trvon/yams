#include <yams/daemon/components/reranker_selection.h>

#include <algorithm>
#include <cctype>
#include <string>
#include <utility>

namespace yams::daemon {

namespace {

std::string toLower(std::string_view value) {
    std::string out(value);
    std::transform(out.begin(), out.end(), out.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return out;
}

RerankerChoice none(std::string warning = {}) {
    return RerankerChoice{RerankerSource::None, "none", std::move(warning)};
}

RerankerChoice simeon(RerankerSource source, bool outerMaxSim) {
    return RerankerChoice{source, outerMaxSim ? "simeon_outer_maxsim" : "simeon_cosine", {}};
}

RerankerChoice colbert() {
    return RerankerChoice{RerankerSource::EmbeddingProvider, "colbert", {}};
}

RerankerChoice chooseAuto(EmbeddingRerankCapability embedding, bool outerMaxSim) {
    switch (embedding) {
        case EmbeddingRerankCapability::SimeonInProcess:
            return simeon(RerankerSource::EmbeddingProvider, outerMaxSim);
        case EmbeddingRerankCapability::Colbert:
            return colbert();
        case EmbeddingRerankCapability::NoProvider:
            return simeon(RerankerSource::DedicatedSimeon, outerMaxSim);
        case EmbeddingRerankCapability::CannotScore:
            break;
    }
    return none();
}

} // namespace

EmbeddingRerankCapability classifyEmbeddingReranker(bool providerAvailable, bool isSimeonProvider,
                                                    std::string_view embeddingModel) {
    if (!providerAvailable) {
        return EmbeddingRerankCapability::NoProvider;
    }
    if (isSimeonProvider) {
        return EmbeddingRerankCapability::SimeonInProcess;
    }
    if (toLower(embeddingModel).find("colbert") != std::string::npos) {
        return EmbeddingRerankCapability::Colbert;
    }
    return EmbeddingRerankCapability::CannotScore;
}

RerankerChoice chooseReranker(std::string_view configuredBackend,
                              EmbeddingRerankCapability embedding, bool simeonOuterMaxSim) {
    const std::string backend = toLower(configuredBackend);

    if (backend.empty() || backend == "auto") {
        return chooseAuto(embedding, simeonOuterMaxSim);
    }
    if (backend == "none" || backend == "off") {
        return none();
    }
    if (backend == "simeon") {
        return simeon(embedding == EmbeddingRerankCapability::SimeonInProcess
                          ? RerankerSource::EmbeddingProvider
                          : RerankerSource::DedicatedSimeon,
                      simeonOuterMaxSim);
    }
    if (backend == "colbert") {
        if (embedding == EmbeddingRerankCapability::Colbert) {
            return colbert();
        }
        return none("reranker_backend='colbert' needs a ColBERT embedding model; reranking is "
                    "off. Use 'simeon' or 'auto' with other embedding models.");
    }
    if (backend == "onnx") {
        // "onnx" named the bge cross-encoder, which the ONNX plugin no longer ships. Its only
        // scorer is ColBERT, so serve that when present and never substitute another scorer.
        constexpr const char* kRemoved =
            "reranker_backend='onnx': the ONNX cross-encoder was removed; the plugin only "
            "reranks with a ColBERT embedding model. Set reranker_backend to 'colbert', "
            "'simeon', 'auto' or 'none'.";
        if (embedding == EmbeddingRerankCapability::Colbert) {
            auto choice = colbert();
            choice.warning = kRemoved;
            return choice;
        }
        return none(kRemoved);
    }

    auto choice = chooseAuto(embedding, simeonOuterMaxSim);
    choice.warning = "unknown reranker_backend='" + backend +
                     "'; using 'auto'. Valid: auto, "
                     "simeon, colbert, none.";
    return choice;
}

} // namespace yams::daemon
