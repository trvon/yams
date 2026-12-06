// Copyright 2025 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <catch2/catch_test_macros.hpp>

#include <sqlite3.h>

#include <yams/cli/doctor/checks/embedding_health.h>
#include <yams/cli/doctor/checks/model_check.h>
#include <yams/cli/doctor/doctor_context.h>
#include <yams/cli/doctor/repairs/vector_fix.h>
#include <yams/cli/yams_cli.h>
#include <yams/config/config_helpers.h>
#include <yams/daemon/ipc/ipc_protocol.h>

#include <filesystem>
#include <memory>
#include <sstream>
#include <string>

#include "../../../common/test_helpers_catch2.h"

namespace fs = std::filesystem;
using namespace yams::cli::doctor;

namespace {

struct DoctorEmbeddingEnv {
    fs::path rootDir;
    fs::path dataDir;
    fs::path configPath;
    fs::path trustFile;
    yams::test::ScopedEnvVar dataEnv;
    yams::test::ScopedEnvVar homeEnv;
    yams::test::ScopedEnvVar userProfileEnv;
    yams::test::ScopedEnvVar configPathEnv;
    yams::test::ScopedEnvVar configEnv;
    yams::test::ScopedEnvVar backendEnv;
    yams::test::ScopedEnvVar modelEnv;
    yams::test::ScopedEnvVar dimEnv;
    yams::test::ScopedEnvVar trustEnv;
    yams::test::ScopedEnvVar strictEnv;

    explicit DoctorEmbeddingEnv(const std::string& configToml)
        : rootDir(yams::test::make_temp_dir("yams_emb_doc_test_")), dataDir(rootDir / "data"),
          configPath(rootDir / "config.toml"), trustFile(rootDir / "plugins.trust"),
          dataEnv("YAMS_DATA_DIR", dataDir.string()), homeEnv("HOME", rootDir.string()),
          userProfileEnv("USERPROFILE", rootDir.string()),
          configPathEnv("YAMS_CONFIG_PATH", configPath.string()),
          configEnv("YAMS_CONFIG", std::nullopt), backendEnv("YAMS_EMBED_BACKEND", std::nullopt),
          modelEnv("YAMS_PREFERRED_MODEL", std::nullopt), dimEnv("YAMS_EMBED_DIM", std::nullopt),
          trustEnv("YAMS_PLUGIN_TRUST_FILE", trustFile.string()),
          strictEnv("YAMS_PLUGIN_DIR_STRICT", "1") {
        fs::create_directories(dataDir);
        yams::test::write_file(configPath, configToml);
    }

    ~DoctorEmbeddingEnv() {
        std::error_code ec;
        fs::remove_all(rootDir, ec);
    }

    void seedVectorsDb(size_t dim, const std::string& modelId) {
        sqlite3* db = nullptr;
        REQUIRE(sqlite3_open((dataDir / "vectors.db").string().c_str(), &db) == SQLITE_OK);
        const std::string sql =
            "CREATE TABLE IF NOT EXISTS vectors("
            "rowid INTEGER PRIMARY KEY, chunk_id TEXT, document_hash TEXT, "
            "embedding BLOB, embedding_dim INTEGER, model_id TEXT);"
            "CREATE INDEX IF NOT EXISTS idx_vectors_model ON vectors(model_id);"
            "INSERT INTO vectors(chunk_id, document_hash, embedding, embedding_dim, model_id) "
            "VALUES('c1', 'd1', zeroblob(" +
            std::to_string(dim * 4) + "), " + std::to_string(dim) + ", '" + modelId + "');";
        char* err = nullptr;
        const int rc = sqlite3_exec(db, sql.c_str(), nullptr, nullptr, &err);
        const std::string errMsg = err ? err : "";
        if (err) {
            sqlite3_free(err);
        }
        INFO(errMsg);
        REQUIRE(rc == SQLITE_OK);
        sqlite3_close(db);
    }

    void seedOnnxModel(const std::string& name, const std::string& configJson = "",
                       bool withTokenizer = true) {
        const auto dir = dataDir / "models" / name;
        fs::create_directories(dir);
        yams::test::write_file(dir / "model.onnx", "stub");
        if (!configJson.empty()) {
            yams::test::write_file(dir / "config.json", configJson);
        }
        if (withTokenizer) {
            yams::test::write_file(dir / "tokenizer.json", "{}");
        }
    }

    std::unique_ptr<yams::cli::YamsCLI> makeCli() const {
        auto cli = std::make_unique<yams::cli::YamsCLI>();
        cli->setDataPath(dataDir);
        return cli;
    }
};

} // namespace

TEST_CASE("EmbeddingHealthCheck surfaces degraded state and foreign embedding space",
          "[doctor][embedding_health][catch2]") {
    SECTION("degraded readiness flags mark check not ok and surface reason") {
        DoctorEmbeddingEnv env(R"toml(
[embeddings]
backend = "onnxruntime"
preferred_model = "all-MiniLM-L6-v2"
)toml");
        auto cli = env.makeCli();
        DoctorContext ctx(cli.get());

        yams::daemon::StatusResponse status;
        status.embeddingAvailable = true;
        status.embeddingBackend = "plugin:ABIModelProvider";
        status.embeddingModel = "all-MiniLM-L6-v2";
        status.embeddingDim = 384;
        status.vectorDbDim = 384;
        status.readinessStates["embedding_degraded"] = true;
        status.readinessStates["embedding_degraded_reason_model_load_failed"] = true;

        EmbeddingHealthCheck check;
        const auto result = check.execute(ctx, &status);
        CHECK_FALSE(result.ok);
        CHECK(result.degraded);
        CHECK(result.degradedReason == "model_load_failed");
        CHECK(result.backend == "onnxruntime");

        std::ostringstream os;
        EmbeddingHealthCheck::render(os, result);
        const auto output = os.str();
        CHECK(output.find("degraded") != std::string::npos);
        CHECK(output.find("model_load_failed") != std::string::npos);
    }

    SECTION("same-dim foreign space marks check not ok") {
        DoctorEmbeddingEnv env(R"toml(
[embeddings]
backend = "simeon"
preferred_model = "simeon-default"
embedding_dim = 1024
)toml");
        env.seedVectorsDb(1024, "ABIModelProvider:bge-large-en-v1.5:v1.2:1024");
        auto cli = env.makeCli();
        DoctorContext ctx(cli.get());

        yams::daemon::StatusResponse status;
        status.embeddingAvailable = true;
        status.embeddingBackend = "plugin:Simeon";
        status.embeddingModel = "simeon-default";
        status.embeddingDim = 1024;
        status.vectorDbDim = 1024;

        EmbeddingHealthCheck check;
        const auto result = check.execute(ctx, &status);
        CHECK_FALSE(result.ok);
        CHECK(result.backend == "simeon");
        CHECK(result.spaceMismatch);
        CHECK(result.foreignEmbeddingSpace ==
              std::optional<std::string>{"ABIModelProvider:bge-large-en-v1.5:v1.2:1024"});

        std::ostringstream os;
        EmbeddingHealthCheck::render(os, result);
        const auto output = os.str();
        CHECK(output.find("bge-large-en-v1.5") != std::string::npos);
    }
}

TEST_CASE("ModelCheck is backend-aware for Simeon and ONNX Runtime",
          "[doctor][model_check][catch2]") {
    SECTION("Simeon backend reports training-free in-process backend and suppresses ONNX companion "
            "alarms") {
        DoctorEmbeddingEnv env(R"toml(
[embeddings]
backend = "simeon"
preferred_model = "simeon-default"
)toml");
        // Leftover ONNX model without config.json or tokenizer.json
        env.seedOnnxModel("nomic-embed-text-v1.5", "", false);

        auto cli = env.makeCli();
        DoctorContext ctx(cli.get());
        ModelCheck check;
        const auto result = check.execute(ctx);
        CHECK(result.backend == "simeon");
        CHECK(result.isTrainingFree);
        CHECK(result.activeModel == "simeon-default");
        CHECK(result.activeDim == 1024U);
        CHECK_FALSE(result.activeModelMissing);

        std::ostringstream os;
        ModelCheck::render(os, result);
        const auto output = os.str();
        CHECK(output.find("Backend: simeon") != std::string::npos);
        CHECK(output.find("training-free") != std::string::npos);
        CHECK(output.find("missing config.json") == std::string::npos);
        CHECK(output.find("missing tokenizer.json") == std::string::npos);
    }

    SECTION(
        "ONNX backend labels metadata dim accurately and warns on missing active model or plugin") {
        DoctorEmbeddingEnv env(R"toml(
[embeddings]
backend = "onnxruntime"
preferred_model = "missing-active-model"
)toml");
        env.seedOnnxModel("custom-512-model", R"({"hidden_size": 512})", true);

        auto cli = env.makeCli();
        DoctorContext ctx(cli.get());
        ModelCheck check;
        const auto result = check.execute(ctx);
        CHECK(result.backend == "onnxruntime");
        CHECK_FALSE(result.isTrainingFree);
        CHECK(result.activeModel == "missing-active-model");
        CHECK(result.activeModelMissing);
        CHECK_FALSE(result.onnxPluginFound);
        REQUIRE(result.models.size() == 1U);
        CHECK(result.models[0].dim == 512);
        CHECK(result.models[0].dimSource == "metadata");

        std::ostringstream os;
        ModelCheck::render(os, result);
        const auto output = os.str();
        CHECK(output.find("Backend: onnxruntime") != std::string::npos);
        CHECK(output.find("dim=512 (metadata)") != std::string::npos);
        CHECK(output.find("dim=512 (heuristic)") == std::string::npos);
        CHECK(output.find("yams_onnx_plugin") != std::string::npos);
        CHECK(output.find("missing-active-model") != std::string::npos);
    }

    SECTION("ONNX backend detects trusted yams_onnx_plugin and healthy active model") {
        DoctorEmbeddingEnv env(R"toml(
[embeddings]
backend = "onnxruntime"
preferred_model = "all-MiniLM-L6-v2"
)toml");
        env.seedOnnxModel("all-MiniLM-L6-v2", "", true);
        const auto pluginDir = env.rootDir / "trusted_plugins";
        fs::create_directories(pluginDir);
        yams::test::write_file(pluginDir / "libyams_onnx_plugin.dylib", "stub");
        yams::test::write_file(env.trustFile, pluginDir.string() + "\n");

        auto cli = env.makeCli();
        DoctorContext ctx(cli.get());
        ModelCheck check;
        const auto result = check.execute(ctx);

        CHECK(result.backend == "onnxruntime");
        CHECK(result.onnxPluginFound);
        CHECK_FALSE(result.activeModelMissing);
        CHECK(result.activeModelMissingConfig);
        CHECK_FALSE(result.activeModelMissingTokenizer);
        REQUIRE(result.models.size() == 1U);
        CHECK(result.models[0].dim == 384);
        CHECK(result.models[0].dimSource == "heuristic");
    }
}

TEST_CASE("VectorFixRepair respects active backend and foreign embedding space",
          "[doctor][vector_fix][catch2]") {
    SECTION("Simeon backend with aligned 1024-d Simeon DB reports no mismatch") {
        DoctorEmbeddingEnv env(R"toml(
[embeddings]
backend = "simeon"
preferred_model = "simeon-default"
)toml");
        env.seedVectorsDb(
            1024,
            "simeon-config-v1:char_and_word:3-5:sketch=4096:output=1024:projection=fwht:l2=1");

        auto cli = env.makeCli();
        DoctorContext ctx(cli.get());
        VectorFixRepair repair(cli.get());
        const auto result = repair.execute(ctx);

        CHECK(result.dbDim == std::optional<size_t>{1024U});
        CHECK_FALSE(result.mismatch);
        CHECK_FALSE(result.fixed);
    }

    SECTION("Simeon backend NEVER overwrites preferred_model with ONNX model for foreign ONNX DB") {
        DoctorEmbeddingEnv env(R"toml(
[embeddings]
backend = "simeon"
preferred_model = "simeon-default"
embedding_dim = 1024
)toml");
        env.seedVectorsDb(384, "ABIModelProvider:all-MiniLM-L6-v2:v1.2:384");
        env.seedOnnxModel("all-MiniLM-L6-v2", R"({"hidden_size": 384})");

        auto cli = env.makeCli();
        DoctorContext ctx(cli.get());
        VectorFixRepair repair(cli.get());
        const auto result = repair.execute(ctx);

        CHECK(result.backend == "simeon");
        CHECK(result.spaceMismatch);
        CHECK(result.foreignEmbeddingSpace ==
              std::optional<std::string>{"ABIModelProvider:all-MiniLM-L6-v2:v1.2:384"});
        CHECK(result.mismatch);
        CHECK_FALSE(result.fixed);
        CHECK(result.error.find("all-MiniLM-L6-v2") != std::string::npos);

        const auto kv = yams::config::parse_simple_toml(env.configPath);
        CHECK(kv.at("embeddings.preferred_model") == "simeon-default");
        CHECK(kv.at("embeddings.backend") == "simeon");
    }

    SECTION("Simeon backend aligns simeon.output_dim when Simeon DB has different dimension") {
        DoctorEmbeddingEnv env(R"toml(
[embeddings]
backend = "simeon"
preferred_model = "simeon-default"
embedding_dim = 1024
)toml");
        env.seedVectorsDb(
            768, "simeon-config-v1:char_and_word:3-5:sketch=4096:output=768:projection=fwht:l2=1");
        env.seedOnnxModel("all-mpnet-base-v2", R"({"hidden_size": 768})");

        auto cli = env.makeCli();
        DoctorContext ctx(cli.get());
        VectorFixRepair repair(cli.get());
        const auto result = repair.execute(ctx);

        CHECK(result.mismatch);
        CHECK(result.fixed);

        const auto kv = yams::config::parse_simple_toml(env.configPath);
        CHECK(kv.at("embeddings.preferred_model") == "simeon-default");
        CHECK(kv.at("embeddings.simeon.output_dim") == "768");
        CHECK(kv.at("embeddings.embedding_dim") == "768");
    }

    SECTION("ONNX backend refuses to mask foreign Simeon vectors as matching ONNX model") {
        DoctorEmbeddingEnv env(R"toml(
[embeddings]
backend = "onnxruntime"
preferred_model = "bge-large-en-v1.5"
)toml");
        env.seedVectorsDb(1024, "simeon-config-v1:char_and_word:3-5:sketch=4096:output=1024");
        env.seedOnnxModel("bge-large-en-v1.5", R"({"hidden_size": 1024})");

        auto cli = env.makeCli();
        DoctorContext ctx(cli.get());
        VectorFixRepair repair(cli.get());
        const auto result = repair.execute(ctx);

        CHECK(result.backend == "onnxruntime");
        CHECK(result.spaceMismatch);
        CHECK(result.mismatch);
        CHECK_FALSE(result.fixed);
        CHECK(result.error.find("simeon") != std::string::npos);
    }

    SECTION(
        "ONNX backend aligns preferred_model and config dims to matching installed ONNX model") {
        DoctorEmbeddingEnv env(R"toml(
[embeddings]
backend = "onnxruntime"
preferred_model = "bge-base-en-v1.5"
)toml");
        env.seedVectorsDb(384, "ABIModelProvider:all-MiniLM-L6-v2:v1.2:384");
        env.seedOnnxModel("all-MiniLM-L6-v2", R"({"hidden_size": 384})");
        env.seedOnnxModel("bge-base-en-v1.5", R"({"hidden_size": 768})");

        auto cli = env.makeCli();
        DoctorContext ctx(cli.get());
        VectorFixRepair repair(cli.get());
        const auto result = repair.execute(ctx);

        CHECK(result.mismatch);
        CHECK(result.fixed);
        CHECK(result.matchingModel == "all-MiniLM-L6-v2");

        const auto kv = yams::config::parse_simple_toml(env.configPath);
        CHECK(kv.at("embeddings.preferred_model") == "all-MiniLM-L6-v2");
        CHECK(kv.at("embeddings.embedding_dim") == "384");
    }

    SECTION("backend=auto with valid Simeon DB and leftover ONNX model does not flag space "
            "mismatch") {
        DoctorEmbeddingEnv env(R"toml(
[embeddings]
backend = "auto"
)toml");
        env.seedVectorsDb(1024, "simeon-config-v1:char_and_word:3-5:sketch=4096:output=1024");
        env.seedOnnxModel("all-MiniLM-L6-v2", R"({"hidden_size": 384})");

        auto cli = env.makeCli();
        DoctorContext ctx(cli.get());

        EmbeddingHealthCheck healthCheck;
        const auto healthRes = healthCheck.execute(ctx, nullptr);
        CHECK(healthRes.ok);
        CHECK_FALSE(healthRes.spaceMismatch);
        CHECK(healthRes.modelId.empty());

        ModelCheck modelCheck;
        const auto modelRes = modelCheck.execute(ctx, nullptr);
        CHECK(modelRes.backend == "auto");
        CHECK(modelRes.activeModel.empty());
    }

    SECTION("unwritable config path (directory) fails cleanly with fixed=false and error") {
        DoctorEmbeddingEnv env(R"toml(
[embeddings]
backend = "simeon"
preferred_model = "simeon-default"
embedding_dim = 1024
)toml");
        env.seedVectorsDb(
            768, "simeon-config-v1:char_and_word:3-5:sketch=4096:output=768:projection=fwht:l2=1");

        // Point config path at an existing directory so write_config_value/write_dimension_config
        // deterministically fails cross-platform (even when running as root).
        const auto unwritableDir = env.rootDir / "config_is_a_dir";
        fs::create_directories(unwritableDir);
        yams::test::ScopedEnvVar badConfigPath{"YAMS_CONFIG_PATH", unwritableDir.string()};
        yams::test::ScopedEnvVar badConfig{"YAMS_CONFIG", unwritableDir.string()};
        yams::test::ScopedEnvVar forceSimeon{"YAMS_EMBED_BACKEND", "simeon"};

        auto cli = env.makeCli();
        DoctorContext ctx(cli.get());
        VectorFixRepair repair(cli.get());
        const auto result = repair.execute(ctx);

        CHECK(result.mismatch);
        CHECK_FALSE(result.fixed);
        CHECK_FALSE(result.error.empty());
        CHECK(result.error.find("Failed to update config") != std::string::npos);
    }

    SECTION("render handles missing dbDim and missing modelDim safely") {
        // 1. dbDim == nullopt with empty error -> no_vectors
        {
            VectorFixRepair::Result r;
            std::ostringstream jsonOut;
            VectorFixRepair::render(jsonOut, r, true);
            CHECK(jsonOut.str().find("\"no_vectors\"") != std::string::npos);

            std::ostringstream textOut;
            VectorFixRepair::render(textOut, r, false);
            CHECK(textOut.str().find("Nothing to fix") != std::string::npos);
        }

        // 2. dbDim == nullopt with non-no-vectors error -> status error
        {
            VectorFixRepair::Result r;
            r.error = "CLI context unavailable";
            std::ostringstream jsonOut;
            VectorFixRepair::render(jsonOut, r, true);
            CHECK(jsonOut.str().find("\"error\"") != std::string::npos);
            CHECK(jsonOut.str().find("CLI context unavailable") != std::string::npos);

            std::ostringstream textOut;
            VectorFixRepair::render(textOut, r, false);
            CHECK(textOut.str().find("CLI context unavailable") != std::string::npos);
            CHECK(textOut.str().find("Nothing to fix") == std::string::npos);
        }

        // 3. dbDim present, modelDim == nullopt, aligned -> ok JSON without unchecked deref
        {
            VectorFixRepair::Result r;
            r.backend = "auto";
            r.dbDim = 1024U;
            r.modelName = "";
            r.mismatch = false;
            std::ostringstream jsonOut;
            VectorFixRepair::render(jsonOut, r, true);
            CHECK(jsonOut.str().find("\"status\":\"ok\"") != std::string::npos);
            CHECK(jsonOut.str().find("\"db_dim\":1024") != std::string::npos);
        }
    }

    SECTION("backend=auto with no preferred_model on 384-d Simeon DB and leftover 384-d ONNX model "
            "refuses to rewrite config") {
        DoctorEmbeddingEnv env(R"toml(
[embeddings]
backend = "auto"
)toml");
        env.seedVectorsDb(384, "simeon-v1-384");
        env.seedOnnxModel("all-MiniLM-L6-v2", R"({"hidden_size": 384})");

        auto cli = env.makeCli();
        DoctorContext ctx(cli.get());
        VectorFixRepair repair(cli.get());
        const auto result = repair.execute(ctx);

        CHECK(result.backend == "auto");
        CHECK(result.dbDim == std::optional<size_t>{384U});
        CHECK_FALSE(result.fixed);
        CHECK_FALSE(result.mismatch);
        CHECK_FALSE(result.error.empty());
        CHECK(result.error.find("embeddings.backend") != std::string::npos);
        CHECK(result.error.find("simeon-v1-384") != std::string::npos);

        // config.toml must remain untouched (no embeddings.preferred_model written)
        const auto kv = yams::config::parse_simple_toml(env.configPath);
        CHECK(kv.find("embeddings.preferred_model") == kv.end());
        CHECK(kv.at("embeddings.backend") == "auto");

        std::ostringstream jsonOut;
        VectorFixRepair::render(jsonOut, result, true);
        CHECK(jsonOut.str().find("\"status\":\"error\"") != std::string::npos);
        CHECK(jsonOut.str().find("simeon-v1-384") != std::string::npos);

        std::ostringstream textOut;
        VectorFixRepair::render(textOut, result, false);
        CHECK(textOut.str().find("embeddings.backend") != std::string::npos);
        CHECK(textOut.str().find("aligned") == std::string::npos);
    }

    SECTION("Simeon fixed_hash_384 / simeon-v1-384 resolves 384-d in ModelCheck and "
            "VectorFixRepair") {
        for (const auto* toml : {
                 R"toml(
[embeddings]
backend = "simeon"
preferred_model = "simeon-v1-384"
)toml",
                 R"toml(
[embeddings]
backend = "simeon"

[embeddings.simeon]
encoder_profile = "fixed_hash_384"
)toml",
             }) {
            DoctorEmbeddingEnv env(toml);
            env.seedVectorsDb(384, "simeon-v1-384");

            auto cli = env.makeCli();
            DoctorContext ctx(cli.get());

            ModelCheck modelCheck;
            const auto modelRes = modelCheck.execute(ctx, nullptr);
            CHECK(modelRes.backend == "simeon");
            CHECK(modelRes.isTrainingFree);
            CHECK(modelRes.activeModel == "simeon-v1-384");
            CHECK(modelRes.activeDim == 384U);

            VectorFixRepair repair(cli.get());
            const auto fixRes = repair.execute(ctx);
            CHECK(fixRes.backend == "simeon");
            CHECK(fixRes.modelName == "simeon-v1-384");
            CHECK(fixRes.modelDim == std::optional<size_t>{384U});
            CHECK(fixRes.dbDim == std::optional<size_t>{384U});
            CHECK_FALSE(fixRes.mismatch);
            CHECK_FALSE(fixRes.spaceMismatch);
            CHECK_FALSE(fixRes.fixed);
            CHECK(fixRes.error.empty());
        }
    }

    SECTION("Simeon same-dim profile mismatch (v1-384 DB vs configurable output_dim=384) is caught "
            "by VectorFixRepair and EmbeddingHealthCheck") {
        DoctorEmbeddingEnv env(R"toml(
[embeddings]
backend = "simeon"

[embeddings.simeon]
output_dim = 384
)toml");
        env.seedVectorsDb(384, "simeon-v1-384");

        auto cli = env.makeCli();
        DoctorContext ctx(cli.get());

        EmbeddingHealthCheck healthCheck;
        const auto healthRes = healthCheck.execute(ctx, nullptr);
        CHECK_FALSE(healthRes.ok);
        CHECK(healthRes.spaceMismatch);
        CHECK(healthRes.foreignEmbeddingSpace == std::optional<std::string>{"simeon-v1-384"});

        VectorFixRepair repair(cli.get());
        const auto fixRes = repair.execute(ctx);
        CHECK(fixRes.backend == "simeon");
        CHECK(fixRes.spaceMismatch);
        CHECK(fixRes.foreignEmbeddingSpace == std::optional<std::string>{"simeon-v1-384"});
        CHECK(fixRes.mismatch);
        CHECK_FALSE(fixRes.fixed);
        CHECK(fixRes.error.find("simeon-v1-384") != std::string::npos);
    }
}
