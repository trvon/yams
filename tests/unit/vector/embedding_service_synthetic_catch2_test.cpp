#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <yams/daemon/components/ConfigResolver.h>
#include <yams/vector/embedding_generator.h>
#include <yams/vector/embedding_service.h>
#include <yams/vector/embedding_service_test_hooks.h>

#include "../../common/test_helpers_catch2.h"

using Catch::Matchers::ContainsSubstring;

namespace yams::vector {

namespace {

class SyntheticTestBackend final : public IEmbeddingBackend {
public:
    explicit SyntheticTestBackend(size_t dim = 384) : dim_(dim) {}

    bool initialize() override {
        initialized_ = true;
        return true;
    }
    void shutdown() override { initialized_ = false; }
    bool isInitialized() const override { return initialized_; }

    Result<std::vector<float>> generateEmbedding(const std::string& text) override {
        if (!initialized_) {
            return Error{ErrorCode::NotInitialized, "SyntheticTestBackend not initialized"};
        }
        std::vector<float> out(dim_, 0.0f);
        if (!out.empty()) {
            out[0] = static_cast<float>(text.size());
        }
        return out;
    }

    Result<std::vector<std::vector<float>>>
    generateEmbeddings(std::span<const std::string> texts) override {
        if (!initialized_) {
            return Error{ErrorCode::NotInitialized, "SyntheticTestBackend not initialized"};
        }
        std::vector<std::vector<float>> out;
        out.reserve(texts.size());
        for (const auto& text : texts) {
            auto single = generateEmbedding(text);
            if (!single) {
                return single.error();
            }
            out.push_back(std::move(single.value()));
        }
        return out;
    }

    size_t getEmbeddingDimension() const override { return dim_; }
    size_t getMaxSequenceLength() const override { return 512; }
    std::string getBackendName() const override { return "SyntheticTest"; }
    bool isAvailable() const override { return true; }
    GenerationStats getStats() const override { return stats_; }
    void resetStats() override { stats_ = GenerationStats{}; }

private:
    size_t dim_;
    bool initialized_{false};
    GenerationStats stats_;
};

} // namespace

TEST_CASE("EmbeddingService returns NotFound when no models are available",
          "[vector][embedding][service][synthetic]") {
    const auto tempDir = yams::test::make_temp_dir("embed_service_no_models_");
    EmbeddingService svc(nullptr, nullptr, tempDir);

    auto result = svc.generateEmbeddingsForDocuments({"doc-a"});
    REQUIRE_FALSE(result);
    CHECK(result.error().code == ErrorCode::NotFound);
    CHECK(result.error().message == "No embedding models available");
}

TEST_CASE("EmbeddingService fails fast on model/db dimension mismatch",
          "[vector][embedding][service][synthetic]") {
    const auto tempDir = yams::test::make_temp_dir("embed_service_dim_mismatch_");

    // Make one discoverable model with MiniLM heuristic (384 dim).
    yams::test::write_file(tempDir / "models" / "all-MiniLM-L6-v2" / "model.onnx", "stub");

    // Force DB target dimension to conflict with runtime provider dimension.
    yams::test::write_file(tempDir / "vectors_sentinel.json", R"({"embedding_dim":1536})");

    // Isolate config/data paths so the host machine's static tables or config cannot override dim.
    yams::test::ScopedEnvVar cfgEnv{"YAMS_CONFIG", (tempDir / "config.toml").string()};
    yams::test::ScopedEnvVar dataDirEnv{"YAMS_DATA_DIR", tempDir.string()};

    auto policy = std::make_shared<daemon::ResolvedEmbeddingConfig>();
    policy->runtime.backend = "simeon";

    EmbeddingService svc(nullptr, nullptr, tempDir, policy);
    auto result = svc.generateEmbeddingsForDocuments({});

    REQUIRE_FALSE(result);
    CHECK(result.error().code == ErrorCode::InvalidState);
    CHECK_THAT(result.error().message, ContainsSubstring("Embedding dimension mismatch"));
    CHECK_THAT(result.error().message, ContainsSubstring("DB expects 1536"));
}

TEST_CASE("EmbeddingGenerator supports custom injected backend without mock env flags",
          "[vector][embedding][generator][synthetic]") {
    EmbeddingConfig cfg;
    cfg.embedding_dim = 16;

    EmbeddingGenerator generator(std::make_unique<SyntheticTestBackend>(16), cfg);
    REQUIRE(generator.initialize());
    CHECK(generator.isInitialized());
    CHECK(generator.getBackendName() == "SyntheticTest");
    CHECK(generator.getEmbeddingDimension() == 16);

    auto emb = generator.generateEmbedding("hello");
    REQUIRE(emb.size() == 16);
    CHECK(emb[0] == 5.0f);

    auto batch = generator.generateEmbeddings({"a", "abc"});
    REQUIRE(batch.size() == 2);
    CHECK(batch[0][0] == 1.0f);
    CHECK(batch[1][0] == 3.0f);
}

TEST_CASE("DaemonBackend refuses initialization inside daemon process to prevent recursive IPC",
          "[vector][embedding][daemon][synthetic]") {
    yams::test::ScopedEnvVar inDaemon{"YAMS_IN_DAEMON", std::string{"1"}};

    EmbeddingConfig cfg;
    cfg.backend = EmbeddingConfig::Backend::Daemon;
    cfg.daemon_auto_start = false;

    EmbeddingGenerator generator(cfg);
    CHECK_FALSE(generator.initialize());
    CHECK_FALSE(generator.isInitialized());
}

TEST_CASE("Adaptive split recovers when only singleton batches succeed",
          "[vector][embedding][service][synthetic]") {
    int calls = 0;
    auto generator = [&](const std::vector<std::string>& batch) {
        ++calls;
        if (batch.size() > 1) {
            return std::vector<std::vector<float>>{};
        }
        return std::vector<std::vector<float>>{{static_cast<float>(batch[0].size())}};
    };

    const std::vector<std::string> texts{"a", "bb", "ccc", "dddd"};
    auto out = testing::generateEmbeddingsAdaptiveSplit(texts, generator);

    REQUIRE(out.size() == texts.size());
    CHECK(out[0][0] == 1.0f);
    CHECK(out[3][0] == 4.0f);
    CHECK(calls > 1);
}

TEST_CASE("Adaptive split returns empty when all retries fail",
          "[vector][embedding][service][synthetic]") {
    auto alwaysFail = [](const std::vector<std::string>&) {
        return std::vector<std::vector<float>>{};
    };

    auto out = testing::generateEmbeddingsAdaptiveSplit({"x", "y", "z"}, alwaysFail);
    CHECK(out.empty());
}

} // namespace yams::vector
