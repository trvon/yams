// Unit tests for DimConsistencyCheck
#include <catch2/catch_test_macros.hpp>

#include <yams/cli/doctor/checks/dim_consistency.h>
#include <yams/cli/doctor/doctor_context.h>
#include <yams/cli/yams_cli.h>
#include <yams/daemon/ipc/ipc_protocol.h>

#include <sqlite3.h>
#include <filesystem>
#include <fstream>
#include <memory>
#include <sstream>

#include "../../../common/test_helpers_catch2.h"

namespace fs = std::filesystem;
using namespace yams::cli::doctor;

namespace {
struct DimTestEnv {
    fs::path dataDir;
    yams::test::ScopedEnvVar dataEnv;
    yams::test::ScopedEnvVar homeEnv;
    yams::test::ScopedEnvVar userProfileEnv;

    DimTestEnv()
        : dataDir(yams::test::make_temp_dir("yams_dim_test_")),
          dataEnv("YAMS_DATA_DIR", dataDir.string()), homeEnv("HOME", dataDir.string()),
          userProfileEnv("USERPROFILE", dataDir.string()) {
        fs::create_directories(dataDir);
    }

    ~DimTestEnv() {
        std::error_code ec;
        fs::remove_all(dataDir, ec);
    }

    std::unique_ptr<yams::cli::YamsCLI> makeCli() { return std::make_unique<yams::cli::YamsCLI>(); }
};
} // namespace

TEST_CASE("DimConsistencyCheck - no daemon status returns empty result",
          "[doctor][dim_consistency]") {
    DimTestEnv env;
    yams::test::ScopedEnvVar configPathEnv{"YAMS_CONFIG_PATH", std::nullopt};
    yams::test::ScopedEnvVar configEnv{"YAMS_CONFIG", std::nullopt};
    yams::test::ScopedEnvVar xdgConfigEnv{"XDG_CONFIG_HOME", (env.dataDir / "xdg_config").string()};
    yams::test::ScopedEnvVar backendEnv{"YAMS_EMBED_BACKEND", std::nullopt};
    yams::test::ScopedEnvVar modelEnv{"YAMS_PREFERRED_MODEL", std::nullopt};
    yams::test::ScopedEnvVar dimEnv{"YAMS_EMBED_DIM", std::nullopt};
    auto cli = env.makeCli();
    DoctorContext ctx(cli.get());

    DimConsistencyCheck check;
    auto result = check.execute(ctx, nullptr);

    CHECK((result.dbDim == 0));
    CHECK((result.targetDim == 0));
    CHECK_FALSE(result.mismatch);
    CHECK_FALSE(result.configInconsistent);
}

TEST_CASE("DimConsistencyCheck uses effective preferred model policy",
          "[doctor][dim_consistency][config][snapshot]") {
    DimTestEnv env;
    const auto configPath = yams::test::write_file(env.dataDir / "config.toml", R"toml(
[embeddings]
backend = "onnxruntime"
preferred_model = "all-MiniLM-L6-v2"

[embeddings.runtime]
preferred_model = "bge-base-en-v1.5"
)toml");
    yams::test::ScopedEnvVar configPathEnvironment{"YAMS_CONFIG_PATH", configPath.string()};
    yams::test::ScopedEnvVar configEnvironment{"YAMS_CONFIG", std::nullopt};
    yams::test::ScopedEnvVar backendEnvironment{"YAMS_EMBED_BACKEND", std::nullopt};
    yams::test::ScopedEnvVar modelEnvironment{"YAMS_PREFERRED_MODEL", std::nullopt};
    yams::test::ScopedEnvVar dimensionEnvironment{"YAMS_EMBED_DIM", std::nullopt};
    auto cli = env.makeCli();
    DoctorContext ctx(cli.get());
    yams::daemon::StatusResponse status;
    status.vectorDbDim = 768;

    DimConsistencyCheck check;
    const auto result = check.execute(ctx, &status);

    CHECK((result.dbDim == 768U));
    CHECK((result.targetDim == 384U));
    CHECK((result.targetSource == "model_heuristic(all-MiniLM-L6-v2)"));
    CHECK(result.mismatch);
    CHECK_FALSE(result.configInconsistent);
}

TEST_CASE("DimConsistencyCheck - renders without daemon status", "[doctor][dim_consistency]") {
    DimConsistencyCheck::Result r;
    r.dbDim = 0;
    r.targetDim = 0;

    std::ostringstream os;
    DimConsistencyCheck::render(os, r);
    auto output = os.str();

    CHECK_FALSE(output.empty());
    CHECK((output.find("not ready") != std::string::npos));
}

TEST_CASE("DimConsistencyCheck - renders mismatch", "[doctor][dim_consistency]") {
    DimConsistencyCheck::Result r;
    r.dbDim = 384;
    r.targetDim = 1024;
    r.targetSource = "daemon_provider";
    r.mismatch = true;

    std::ostringstream os;
    DimConsistencyCheck::render(os, r);
    auto output = os.str();

    CHECK_FALSE(output.empty());
    CHECK((output.find("384") != std::string::npos));
    CHECK((output.find("1024") != std::string::npos));
    CHECK((output.find("mismatch") != std::string::npos));
}

TEST_CASE("DimConsistencyCheck - renders match", "[doctor][dim_consistency]") {
    DimConsistencyCheck::Result r;
    r.dbDim = 384;
    r.targetDim = 384;
    r.targetSource = "config";
    r.mismatch = false;

    std::ostringstream os;
    DimConsistencyCheck::render(os, r);
    auto output = os.str();

    CHECK_FALSE(output.empty());
    CHECK((output.find("matches") != std::string::npos));
}

TEST_CASE("DimConsistencyCheck - offline Simeon detects mismatch against 384-d ONNX DB",
          "[doctor][dim_consistency][simeon]") {
    DimTestEnv env;
    const auto configPath = yams::test::write_file(env.dataDir / "config.toml", R"toml(
[embeddings]
backend = "simeon"
preferred_model = "simeon-default"
)toml");
    yams::test::ScopedEnvVar configPathEnv{"YAMS_CONFIG_PATH", configPath.string()};
    yams::test::ScopedEnvVar configEnv{"YAMS_CONFIG", std::nullopt};
    yams::test::ScopedEnvVar backendEnv{"YAMS_EMBED_BACKEND", std::nullopt};
    yams::test::ScopedEnvVar modelEnv{"YAMS_PREFERRED_MODEL", std::nullopt};
    yams::test::ScopedEnvVar dimEnv{"YAMS_EMBED_DIM", std::nullopt};

    sqlite3* db = nullptr;
    REQUIRE(sqlite3_open((env.dataDir / "vectors.db").string().c_str(), &db) == SQLITE_OK);
    REQUIRE(
        sqlite3_exec(db,
                     "CREATE TABLE vectors(rowid INTEGER PRIMARY KEY, chunk_id TEXT, "
                     "document_hash TEXT, embedding BLOB, embedding_dim INTEGER, model_id TEXT);"
                     "INSERT INTO vectors VALUES(1, 'c1', 'd1', zeroblob(1536), 384, "
                     "'ABIModelProvider:all-MiniLM-L6-v2:v1.2:384');",
                     nullptr, nullptr, nullptr) == SQLITE_OK);
    sqlite3_close(db);

    auto cli = env.makeCli();
    DoctorContext ctx(cli.get());
    DimConsistencyCheck check;
    const auto result = check.execute(ctx, nullptr);

    CHECK(result.backend == "simeon");
    CHECK(result.preferredModel == "simeon-default");
    CHECK(result.dbDim == 384U);
    CHECK(result.targetDim == 1024U);
    CHECK(result.targetSource == "simeon_default");
    CHECK(result.mismatch);
    CHECK(result.spaceMismatch);
    CHECK(result.foreignEmbeddingSpace ==
          std::optional<std::string>{"ABIModelProvider:all-MiniLM-L6-v2:v1.2:384"});
}

TEST_CASE("DimConsistencyCheck - offline ONNX discovers installed model when preferred_model unset",
          "[doctor][dim_consistency][onnx]") {
    DimTestEnv env;
    const auto configPath = yams::test::write_file(env.dataDir / "config.toml", R"toml(
[embeddings]
backend = "onnxruntime"
)toml");
    const auto modelDir = env.dataDir / "models" / "all-MiniLM-L6-v2";
    fs::create_directories(modelDir);
    yams::test::write_file(modelDir / "model.onnx", "stub");
    yams::test::write_file(modelDir / "config.json", R"({"hidden_size": 384})");

    yams::test::ScopedEnvVar configPathEnv{"YAMS_CONFIG_PATH", configPath.string()};
    yams::test::ScopedEnvVar configEnv{"YAMS_CONFIG", std::nullopt};
    yams::test::ScopedEnvVar backendEnv{"YAMS_EMBED_BACKEND", std::nullopt};
    yams::test::ScopedEnvVar modelEnv{"YAMS_PREFERRED_MODEL", std::nullopt};
    yams::test::ScopedEnvVar dimEnv{"YAMS_EMBED_DIM", std::nullopt};

    sqlite3* db = nullptr;
    REQUIRE(sqlite3_open((env.dataDir / "vectors.db").string().c_str(), &db) == SQLITE_OK);
    REQUIRE(
        sqlite3_exec(
            db,
            "CREATE TABLE vectors(rowid INTEGER PRIMARY KEY, chunk_id TEXT, "
            "document_hash TEXT, embedding BLOB, embedding_dim INTEGER, model_id TEXT);"
            "INSERT INTO vectors VALUES(1, 'c1', 'd1', zeroblob(4096), 1024, "
            "'simeon-config-v1:char_and_word:3-5:sketch=4096:output=1024:projection=fwht:l2=1');",
            nullptr, nullptr, nullptr) == SQLITE_OK);
    sqlite3_close(db);

    auto cli = env.makeCli();
    DoctorContext ctx(cli.get());
    DimConsistencyCheck check;
    const auto result = check.execute(ctx, nullptr);

    CHECK(result.backend == "onnxruntime");
    CHECK(result.preferredModel == "all-MiniLM-L6-v2");
    CHECK(result.dbDim == 1024U);
    CHECK(result.targetDim == 384U);
    CHECK(result.targetSource == "model_metadata(all-MiniLM-L6-v2)");
    CHECK(result.mismatch);
    CHECK(result.spaceMismatch);
    REQUIRE(result.foreignEmbeddingSpace.has_value());
    CHECK(result.foreignEmbeddingSpace->find("simeon-config-v1:") == 0U);
}

TEST_CASE("DimConsistencyCheck - detects same-dim foreign embedding space (1024-d ONNX vs Simeon)",
          "[doctor][dim_consistency][space]") {
    DimTestEnv env;
    const auto configPath = yams::test::write_file(env.dataDir / "config.toml", R"toml(
[embeddings]
backend = "simeon"
preferred_model = "simeon-default"
embedding_dim = 1024
)toml");
    yams::test::ScopedEnvVar configPathEnv{"YAMS_CONFIG_PATH", configPath.string()};
    yams::test::ScopedEnvVar configEnv{"YAMS_CONFIG", std::nullopt};
    yams::test::ScopedEnvVar backendEnv{"YAMS_EMBED_BACKEND", std::nullopt};
    yams::test::ScopedEnvVar modelEnv{"YAMS_PREFERRED_MODEL", std::nullopt};
    yams::test::ScopedEnvVar dimEnv{"YAMS_EMBED_DIM", std::nullopt};

    sqlite3* db = nullptr;
    REQUIRE(sqlite3_open((env.dataDir / "vectors.db").string().c_str(), &db) == SQLITE_OK);
    REQUIRE(
        sqlite3_exec(db,
                     "CREATE TABLE vectors(rowid INTEGER PRIMARY KEY, chunk_id TEXT, "
                     "document_hash TEXT, embedding BLOB, embedding_dim INTEGER, model_id TEXT);"
                     "INSERT INTO vectors VALUES(1, 'c1', 'd1', zeroblob(4096), 1024, "
                     "'ABIModelProvider:bge-large-en-v1.5:v1.2:1024');",
                     nullptr, nullptr, nullptr) == SQLITE_OK);
    sqlite3_close(db);

    auto cli = env.makeCli();
    DoctorContext ctx(cli.get());
    DimConsistencyCheck check;
    const auto result = check.execute(ctx, nullptr);

    CHECK(result.backend == "simeon");
    CHECK(result.dbDim == 1024U);
    CHECK(result.targetDim == 1024U);
    CHECK_FALSE(result.mismatch);
    CHECK(result.spaceMismatch);
    CHECK(result.foreignEmbeddingSpace ==
          std::optional<std::string>{"ABIModelProvider:bge-large-en-v1.5:v1.2:1024"});

    std::ostringstream os;
    DimConsistencyCheck::render(os, result);
    const auto output = os.str();
    CHECK(output.find("bge-large-en-v1.5") != std::string::npos);
    CHECK(output.find("Embedding dimension matches model.") == std::string::npos);
}

TEST_CASE("DimConsistencyCheck - aligned Simeon DB has no dimension or space mismatch",
          "[doctor][dim_consistency][simeon]") {
    DimTestEnv env;
    const auto configPath = yams::test::write_file(env.dataDir / "config.toml", R"toml(
[embeddings]
backend = "simeon"
preferred_model = "simeon-default"
)toml");
    yams::test::ScopedEnvVar configPathEnv{"YAMS_CONFIG_PATH", configPath.string()};
    yams::test::ScopedEnvVar configEnv{"YAMS_CONFIG", std::nullopt};
    yams::test::ScopedEnvVar backendEnv{"YAMS_EMBED_BACKEND", std::nullopt};
    yams::test::ScopedEnvVar modelEnv{"YAMS_PREFERRED_MODEL", std::nullopt};
    yams::test::ScopedEnvVar dimEnv{"YAMS_EMBED_DIM", std::nullopt};

    sqlite3* db = nullptr;
    REQUIRE(sqlite3_open((env.dataDir / "vectors.db").string().c_str(), &db) == SQLITE_OK);
    REQUIRE(
        sqlite3_exec(
            db,
            "CREATE TABLE vectors(rowid INTEGER PRIMARY KEY, chunk_id TEXT, "
            "document_hash TEXT, embedding BLOB, embedding_dim INTEGER, model_id TEXT);"
            "INSERT INTO vectors VALUES(1, 'c1', 'd1', zeroblob(4096), 1024, "
            "'simeon-config-v1:char_and_word:3-5:sketch=4096:output=1024:projection=fwht:l2=1');",
            nullptr, nullptr, nullptr) == SQLITE_OK);
    sqlite3_close(db);

    auto cli = env.makeCli();
    DoctorContext ctx(cli.get());
    DimConsistencyCheck check;
    const auto result = check.execute(ctx, nullptr);

    CHECK(result.backend == "simeon");
    CHECK(result.dbDim == 1024U);
    CHECK(result.targetDim == 1024U);
    CHECK_FALSE(result.mismatch);
    CHECK_FALSE(result.spaceMismatch);
    CHECK_FALSE(result.foreignEmbeddingSpace.has_value());
}

TEST_CASE("DimConsistencyCheck - backend=auto does not eagerly bind leftover ONNX model against "
          "Simeon DB",
          "[doctor][dim_consistency][auto]") {
    DimTestEnv env;
    const auto configPath = yams::test::write_file(env.dataDir / "config.toml", R"toml(
[embeddings]
backend = "auto"
)toml");
    const auto leftoverModelDir = env.dataDir / "models" / "all-MiniLM-L6-v2";
    fs::create_directories(leftoverModelDir);
    yams::test::write_file(leftoverModelDir / "model.onnx", "stub");
    yams::test::write_file(leftoverModelDir / "config.json", R"({"hidden_size": 384})");

    yams::test::ScopedEnvVar configPathEnv{"YAMS_CONFIG_PATH", configPath.string()};
    yams::test::ScopedEnvVar configEnv{"YAMS_CONFIG", std::nullopt};
    yams::test::ScopedEnvVar xdgConfigEnv{"XDG_CONFIG_HOME", (env.dataDir / "xdg_config").string()};
    yams::test::ScopedEnvVar backendEnv{"YAMS_EMBED_BACKEND", std::nullopt};
    yams::test::ScopedEnvVar modelEnv{"YAMS_PREFERRED_MODEL", std::nullopt};
    yams::test::ScopedEnvVar dimEnv{"YAMS_EMBED_DIM", std::nullopt};

    sqlite3* db = nullptr;
    REQUIRE(sqlite3_open((env.dataDir / "vectors.db").string().c_str(), &db) == SQLITE_OK);
    REQUIRE(
        sqlite3_exec(
            db,
            "CREATE TABLE vectors(rowid INTEGER PRIMARY KEY, chunk_id TEXT, "
            "document_hash TEXT, embedding BLOB, embedding_dim INTEGER, model_id TEXT);"
            "INSERT INTO vectors VALUES(1, 'c1', 'd1', zeroblob(4096), 1024, "
            "'simeon-config-v1:char_and_word:3-5:sketch=4096:output=1024:projection=fwht:l2=1');",
            nullptr, nullptr, nullptr) == SQLITE_OK);
    sqlite3_close(db);

    auto cli = env.makeCli();
    DoctorContext ctx(cli.get());
    DimConsistencyCheck check;
    const auto result = check.execute(ctx, nullptr);

    CHECK(result.backend == "auto");
    CHECK(result.preferredModel.empty());
    CHECK(result.dbDim == 1024U);
    CHECK(result.targetDim == 0U);
    CHECK_FALSE(result.mismatch);
    CHECK_FALSE(result.spaceMismatch);
    CHECK_FALSE(result.foreignEmbeddingSpace.has_value());
}

TEST_CASE("DimConsistencyCheck - simeon-v1-384 / fixed_hash_384 resolves 384-d and aligns",
          "[doctor][dim_consistency][simeon]") {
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
        DimTestEnv env;
        const auto configPath = yams::test::write_file(env.dataDir / "config.toml", toml);
        yams::test::ScopedEnvVar configPathEnv{"YAMS_CONFIG_PATH", configPath.string()};
        yams::test::ScopedEnvVar configEnv{"YAMS_CONFIG", std::nullopt};
        yams::test::ScopedEnvVar backendEnv{"YAMS_EMBED_BACKEND", std::nullopt};
        yams::test::ScopedEnvVar modelEnv{"YAMS_PREFERRED_MODEL", std::nullopt};
        yams::test::ScopedEnvVar dimEnv{"YAMS_EMBED_DIM", std::nullopt};

        sqlite3* db = nullptr;
        REQUIRE(sqlite3_open((env.dataDir / "vectors.db").string().c_str(), &db) == SQLITE_OK);
        REQUIRE(sqlite3_exec(
                    db,
                    "CREATE TABLE vectors(rowid INTEGER PRIMARY KEY, chunk_id TEXT, "
                    "document_hash TEXT, embedding BLOB, embedding_dim INTEGER, model_id TEXT);"
                    "INSERT INTO vectors VALUES(1, 'c1', 'd1', zeroblob(1536), 384, "
                    "'simeon-v1-384');",
                    nullptr, nullptr, nullptr) == SQLITE_OK);
        sqlite3_close(db);

        auto cli = env.makeCli();
        DoctorContext ctx(cli.get());
        DimConsistencyCheck check;
        const auto result = check.execute(ctx, nullptr);

        CHECK(result.backend == "simeon");
        CHECK(result.preferredModel == "simeon-v1-384");
        CHECK(result.dbDim == 384U);
        CHECK(result.targetDim == 384U);
        CHECK(result.targetSource == "simeon_profile(simeon-v1-384)");
        CHECK_FALSE(result.mismatch);
        CHECK_FALSE(result.spaceMismatch);
        CHECK_FALSE(result.foreignEmbeddingSpace.has_value());
    }
}

TEST_CASE("DimConsistencyCheck - detects same-dim Simeon profile mismatch (v1-384 vs config-384)",
          "[doctor][dim_consistency][simeon][space]") {
    const std::string config384 =
        "simeon-config-v1:char_and_word:3-5:sketch=4096:output=384:projection=fwht:l2=1";

    SECTION("DB has simeon-v1-384 while config uses configurable output_dim=384") {
        DimTestEnv env;
        const auto configPath = yams::test::write_file(env.dataDir / "config.toml", R"toml(
[embeddings]
backend = "simeon"

[embeddings.simeon]
output_dim = 384
)toml");
        yams::test::ScopedEnvVar configPathEnv{"YAMS_CONFIG_PATH", configPath.string()};
        yams::test::ScopedEnvVar configEnv{"YAMS_CONFIG", std::nullopt};
        yams::test::ScopedEnvVar backendEnv{"YAMS_EMBED_BACKEND", std::nullopt};
        yams::test::ScopedEnvVar modelEnv{"YAMS_PREFERRED_MODEL", std::nullopt};
        yams::test::ScopedEnvVar dimEnv{"YAMS_EMBED_DIM", std::nullopt};

        sqlite3* db = nullptr;
        REQUIRE(sqlite3_open((env.dataDir / "vectors.db").string().c_str(), &db) == SQLITE_OK);
        REQUIRE(sqlite3_exec(
                    db,
                    "CREATE TABLE vectors(rowid INTEGER PRIMARY KEY, chunk_id TEXT, "
                    "document_hash TEXT, embedding BLOB, embedding_dim INTEGER, model_id TEXT);"
                    "INSERT INTO vectors VALUES(1, 'c1', 'd1', zeroblob(1536), 384, "
                    "'simeon-v1-384');",
                    nullptr, nullptr, nullptr) == SQLITE_OK);
        sqlite3_close(db);

        auto cli = env.makeCli();
        DoctorContext ctx(cli.get());
        DimConsistencyCheck check;
        const auto result = check.execute(ctx, nullptr);

        CHECK(result.backend == "simeon");
        CHECK(result.dbDim == 384U);
        CHECK(result.targetDim == 384U);
        CHECK_FALSE(result.mismatch);
        CHECK(result.spaceMismatch);
        CHECK(result.foreignEmbeddingSpace == std::optional<std::string>{"simeon-v1-384"});
    }

    SECTION("DB has configurable output_dim=384 while config uses fixed_hash_384") {
        DimTestEnv env;
        const auto configPath = yams::test::write_file(env.dataDir / "config.toml", R"toml(
[embeddings]
backend = "simeon"

[embeddings.simeon]
encoder_profile = "fixed_hash_384"
)toml");
        yams::test::ScopedEnvVar configPathEnv{"YAMS_CONFIG_PATH", configPath.string()};
        yams::test::ScopedEnvVar configEnv{"YAMS_CONFIG", std::nullopt};
        yams::test::ScopedEnvVar backendEnv{"YAMS_EMBED_BACKEND", std::nullopt};
        yams::test::ScopedEnvVar modelEnv{"YAMS_PREFERRED_MODEL", std::nullopt};
        yams::test::ScopedEnvVar dimEnv{"YAMS_EMBED_DIM", std::nullopt};

        sqlite3* db = nullptr;
        REQUIRE(sqlite3_open((env.dataDir / "vectors.db").string().c_str(), &db) == SQLITE_OK);
        const std::string sql =
            "CREATE TABLE vectors(rowid INTEGER PRIMARY KEY, chunk_id TEXT, "
            "document_hash TEXT, embedding BLOB, embedding_dim INTEGER, model_id TEXT);"
            "INSERT INTO vectors VALUES(1, 'c1', 'd1', zeroblob(1536), 384, '" +
            config384 + "');";
        REQUIRE(sqlite3_exec(db, sql.c_str(), nullptr, nullptr, nullptr) == SQLITE_OK);
        sqlite3_close(db);

        auto cli = env.makeCli();
        DoctorContext ctx(cli.get());
        DimConsistencyCheck check;
        const auto result = check.execute(ctx, nullptr);

        CHECK(result.backend == "simeon");
        CHECK(result.dbDim == 384U);
        CHECK(result.targetDim == 384U);
        CHECK_FALSE(result.mismatch);
        CHECK(result.spaceMismatch);
        CHECK(result.foreignEmbeddingSpace == std::optional<std::string>{config384});
    }
}
