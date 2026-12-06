#include <catch2/catch_test_macros.hpp>

#include <yams/vector/dim_resolver.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <string>

namespace {

std::filesystem::path makeTempDir() {
    const auto base = std::filesystem::temp_directory_path();
    const auto stamp = std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
    auto dir = base / ("yams_dim_resolver_" + stamp);
    std::filesystem::create_directories(dir);
    return dir;
}

} // namespace

TEST_CASE("dimres::resolve_dim preserves existing sentinel dimensions",
          "[vector][dim-resolver][catch2]") {
    auto dir = makeTempDir();
    auto sentinel = dir / "vectors_sentinel.json";
    {
        std::ofstream out(sentinel);
        REQUIRE(out.good());
        out << R"({"embedding_dim":384})";
    }

    CHECK(yams::vector::dimres::resolve_dim(dir, 1024) == 384u);

    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
}

TEST_CASE("dimres::resolve_dim falls back to promoted 1024 default for new installs",
          "[vector][dim-resolver][catch2]") {
    auto dir = makeTempDir();
    CHECK(yams::vector::dimres::resolve_dim(dir, 0) == 1024u);

    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
}

TEST_CASE("dimres::dim_from_model_name recognizes simeon sentinels",
          "[vector][dim-resolver][simeon][catch2]") {
    CHECK(yams::vector::dimres::dim_from_model_name("simeon-default") ==
          std::optional<std::size_t>{1024u});
    CHECK(yams::vector::dimres::dim_from_model_name("simeon") == std::optional<std::size_t>{1024u});
    CHECK(yams::vector::dimres::dim_from_model_name("Simeon-Default") ==
          std::optional<std::size_t>{1024u});
}

TEST_CASE("dimres::dim_from_model_config reads all standard ONNX keys and meta files",
          "[vector][dim-resolver][onnx][catch2]") {
    const auto writeJson = [](const std::filesystem::path& p, const std::string& body) {
        std::ofstream out(p);
        REQUIRE(out.good());
        out << body;
    };

    SECTION("n_embd in config.json") {
        auto dir = makeTempDir();
        writeJson(dir / "config.json", R"({"n_embd": 768})");
        CHECK(yams::vector::dimres::dim_from_model_config(dir) == std::optional<std::size_t>{768u});
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
    }

    SECTION("embedding_dimension in sentence_bert_config.json takes priority over config.json") {
        auto dir = makeTempDir();
        writeJson(dir / "sentence_bert_config.json", R"({"embedding_dimension": 512})");
        writeJson(dir / "config.json", R"({"hidden_size": 768})");
        CHECK(yams::vector::dimres::dim_from_model_config(dir) == std::optional<std::size_t>{512u});
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
    }

    SECTION("embedding_dim in model.onnx.yams.meta.json") {
        auto dir = makeTempDir();
        writeJson(dir / "model.onnx.yams.meta.json", R"({"embedding_dim": 1024})");
        CHECK(yams::vector::dimres::dim_from_model_config(dir) ==
              std::optional<std::size_t>{1024u});
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
    }

    SECTION("guards non-positive dimensions and falls through to valid key/file") {
        auto dir = makeTempDir();
        writeJson(dir / "sentence_bert_config.json", R"({"embedding_dimension": 0, "dim": -4})");
        writeJson(dir / "config.json.yams.meta.json", R"({"output_embedding_size": 384})");
        CHECK(yams::vector::dimres::dim_from_model_config(dir) == std::optional<std::size_t>{384u});
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
    }
}
