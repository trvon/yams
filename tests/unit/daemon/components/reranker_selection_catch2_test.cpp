#include <catch2/catch_test_macros.hpp>

#include <yams/daemon/components/reranker_selection.h>

using yams::daemon::chooseReranker;
using yams::daemon::classifyEmbeddingReranker;
using yams::daemon::EmbeddingRerankCapability;
using yams::daemon::RerankerSource;

TEST_CASE("classifyEmbeddingReranker maps the adopted embedding provider", "[daemon][reranker]") {
    using Cap = EmbeddingRerankCapability;
    CHECK(classifyEmbeddingReranker(false, false, "") == Cap::NoProvider);
    CHECK(classifyEmbeddingReranker(false, true, "") == Cap::NoProvider);
    CHECK(classifyEmbeddingReranker(true, true, "simeon") == Cap::SimeonInProcess);
    CHECK(classifyEmbeddingReranker(true, false, "colbert-ir/colbertv2.0") == Cap::Colbert);
    CHECK(classifyEmbeddingReranker(true, false, "answerai-ColBERT-small-v1") == Cap::Colbert);
    CHECK(classifyEmbeddingReranker(true, false, "all-MiniLM-L6-v2") == Cap::CannotScore);
    CHECK(classifyEmbeddingReranker(true, false, "") == Cap::CannotScore);
}

TEST_CASE("Simeon embeddings rerank with the embedding provider, not a second copy",
          "[daemon][reranker]") {
    for (const char* backend : {"auto", "simeon", "", "AUTO"}) {
        INFO("backend=" << backend);
        auto choice = chooseReranker(backend, EmbeddingRerankCapability::SimeonInProcess, false);
        CHECK(choice.source == RerankerSource::EmbeddingProvider);
        CHECK(choice.scoringMode == "simeon_cosine");
        CHECK(choice.warning.empty());
    }
    auto outer = chooseReranker("auto", EmbeddingRerankCapability::SimeonInProcess, true);
    CHECK(outer.source == RerankerSource::EmbeddingProvider);
    CHECK(outer.scoringMode == "simeon_outer_maxsim");
}

TEST_CASE("onnx and colbert never fall back to the embedding provider silently",
          "[daemon][reranker]") {
    for (const char* backend : {"onnx", "colbert"}) {
        INFO("backend=" << backend);
        for (auto cap :
             {EmbeddingRerankCapability::SimeonInProcess, EmbeddingRerankCapability::CannotScore,
              EmbeddingRerankCapability::NoProvider}) {
            auto choice = chooseReranker(backend, cap, false);
            CHECK(choice.source == RerankerSource::None);
            CHECK(choice.scoringMode == "none");
            CHECK_FALSE(choice.warning.empty());
        }
    }
}

TEST_CASE("a ColBERT embedding model serves onnx, colbert and auto", "[daemon][reranker]") {
    for (const char* backend : {"auto", "colbert", "onnx"}) {
        INFO("backend=" << backend);
        auto choice = chooseReranker(backend, EmbeddingRerankCapability::Colbert, false);
        CHECK(choice.source == RerankerSource::EmbeddingProvider);
        CHECK(choice.scoringMode == "colbert");
    }
    CHECK(chooseReranker("colbert", EmbeddingRerankCapability::Colbert, false).warning.empty());
    // "onnx" named the removed cross-encoder: it still works here but asks for a rename.
    CHECK_FALSE(chooseReranker("onnx", EmbeddingRerankCapability::Colbert, false).warning.empty());
}

TEST_CASE("explicit simeon without Simeon embeddings uses the dedicated provider",
          "[daemon][reranker]") {
    for (auto cap : {EmbeddingRerankCapability::Colbert, EmbeddingRerankCapability::CannotScore,
                     EmbeddingRerankCapability::NoProvider}) {
        auto choice = chooseReranker("simeon", cap, true);
        CHECK(choice.source == RerankerSource::DedicatedSimeon);
        CHECK(choice.scoringMode == "simeon_outer_maxsim");
        CHECK(choice.warning.empty());
    }
}

TEST_CASE("auto keeps today's effective behaviour for other providers", "[daemon][reranker]") {
    // No embedding provider yet: the dedicated Simeon reranker, as before.
    auto none = chooseReranker("auto", EmbeddingRerankCapability::NoProvider, false);
    CHECK(none.source == RerankerSource::DedicatedSimeon);
    CHECK(none.scoringMode == "simeon_cosine");
    // A plugin model that cannot score used to fail every query; now it is not wired at all.
    auto cannot = chooseReranker("auto", EmbeddingRerankCapability::CannotScore, false);
    CHECK(cannot.source == RerankerSource::None);
    CHECK(cannot.warning.empty());
}

TEST_CASE("none/off disable reranking; unknown names warn and act as auto", "[daemon][reranker]") {
    for (const char* backend : {"none", "off", "OFF"}) {
        auto choice = chooseReranker(backend, EmbeddingRerankCapability::SimeonInProcess, false);
        CHECK(choice.source == RerankerSource::None);
        CHECK(choice.warning.empty());
    }
    auto unknown = chooseReranker("bge", EmbeddingRerankCapability::SimeonInProcess, false);
    CHECK(unknown.source == RerankerSource::EmbeddingProvider);
    CHECK_FALSE(unknown.warning.empty());
}
