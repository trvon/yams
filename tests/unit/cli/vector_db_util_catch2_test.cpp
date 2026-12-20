#include <catch2/catch_test_macros.hpp>

#include <sqlite3.h>

#include <filesystem>
#include <fstream>
#include <optional>
#include <string>

#include <yams/cli/doctor_checks.h>
#include <yams/cli/vector_db_util.h>
#include <yams/cli/yams_cli.h>
#include <yams/daemon/components/ConfigResolver.h>

#include "../../common/test_helpers_catch2.h"

extern "C" int sqlite3_vec_init(sqlite3* db, char** pzErrMsg, const sqlite3_api_routines* pApi);

namespace yams::cli::vecutil {
namespace {

namespace fs = std::filesystem;

struct TempDb {
    fs::path dir;
    fs::path dbPath;

    TempDb() : dir(yams::test::make_temp_dir("yams_vecutil_catch2_")), dbPath(dir / "vectors.db") {
        fs::create_directories(dir);
    }

    ~TempDb() {
        std::error_code ec;
        fs::remove_all(dir, ec);
    }
};

void exec(sqlite3* db, const char* sql) {
    char* err = nullptr;
    const int rc = sqlite3_exec(db, sql, nullptr, nullptr, &err);
    INFO(std::string(sql));
    INFO(std::string(err ? err : ""));
    REQUIRE((rc == SQLITE_OK));
    if (err) {
        sqlite3_free(err);
    }
}

} // namespace

TEST_CASE("vecutil validateVecSchema reports missing database", "[cli][vecutil][catch2]") {
    TempDb temp;

    const auto result = validateVecSchema(temp.dbPath);
    CHECK_FALSE(result.exists);
    CHECK_FALSE(result.vec0Available);
    CHECK_FALSE(result.schemaValid);
    CHECK((result.error == "Database file does not exist"));
}

TEST_CASE("vecutil initVecModule validates null handle", "[cli][vecutil][catch2]") {
    auto result = initVecModule(nullptr);
    REQUIRE_FALSE(result.has_value());
    CHECK((result.error().message.find("Null database handle") != std::string::npos));
}

TEST_CASE("vecutil validateVecSchema recognizes vec0 virtual table schema",
          "[cli][vecutil][vec0][catch2]") {
    TempDb temp;

    sqlite3* db = nullptr;
    REQUIRE((sqlite3_open(temp.dbPath.string().c_str(), &db) == SQLITE_OK));
    REQUIRE((sqlite3_vec_init(db, nullptr, nullptr) == SQLITE_OK));
    exec(db, "CREATE VIRTUAL TABLE doc_embeddings USING vec0(embedding float[8])");
    sqlite3_close(db);

    const auto result = validateVecSchema(temp.dbPath);
    CHECK(result.exists);
    CHECK(result.vec0Available);
    CHECK(result.schemaValid);
    CHECK(result.usesVec0);
    REQUIRE(result.dimension.has_value());
    CHECK((result.dimension.value() == 8));
    CHECK((result.ddl.find("USING vec0") != std::string::npos));
}

TEST_CASE("vecutil resolves configured dimension through effective embedding policy",
          "[cli][vecutil][config][snapshot][catch2]") {
    TempDb temp;
    const auto configPath = yams::test::write_file(temp.dir / "config.toml", R"toml(
[embeddings]
backend = "onnxruntime"
preferred_model = "all-MiniLM-L6-v2"
embedding_dim = 16

[vector_database]
embedding_dim = 32
)toml");
    yams::test::ScopedEnvVar configPathEnvironment{"YAMS_CONFIG_PATH", configPath.string()};
    yams::test::ScopedEnvVar configEnvironment{"YAMS_CONFIG", std::nullopt};
    yams::test::ScopedEnvVar dimensionEnvironment{"YAMS_EMBED_DIM", "64"};
    yams::test::ScopedEnvVar backendEnvironment{"YAMS_EMBED_BACKEND", std::nullopt};
    yams::test::ScopedEnvVar modelEnvironment{"YAMS_PREFERRED_MODEL", std::nullopt};

    const auto result = resolveEmbeddingDimension(nullptr, temp.dir);

    CHECK((result.dimension == 16U));
    CHECK((result.source == "config"));
}

TEST_CASE("vecutil uses effective preferred model for dimension fallback",
          "[cli][vecutil][config][snapshot][catch2]") {
    TempDb temp;
    const auto configPath = yams::test::write_file(temp.dir / "config.toml", R"toml(
[embeddings]
backend = "onnxruntime"
preferred_model = "all-MiniLM-L6-v2"
)toml");
    yams::test::ScopedEnvVar configPathEnvironment{"YAMS_CONFIG_PATH", configPath.string()};
    yams::test::ScopedEnvVar configEnvironment{"YAMS_CONFIG", std::nullopt};
    yams::test::ScopedEnvVar dimensionEnvironment{"YAMS_EMBED_DIM", std::nullopt};
    yams::test::ScopedEnvVar backendEnvironment{"YAMS_EMBED_BACKEND", std::nullopt};
    yams::test::ScopedEnvVar modelEnvironment{"YAMS_PREFERRED_MODEL", std::nullopt};

    const auto result = resolveEmbeddingDimension(nullptr, temp.dir);

    CHECK((result.dimension == 384U));
    CHECK((result.source == "model"));
}

TEST_CASE("vecutil preserves the CLI embedding snapshot after ambient config changes",
          "[cli][vecutil][config][snapshot][catch2]") {
    TempDb temp;
    const auto initialConfig = yams::test::write_file(temp.dir / "initial.toml", R"toml(
[embeddings]
backend = "simeon"
preferred_model = "simeon-default"
embedding_dim = 16
)toml");
    const auto changedConfig = yams::test::write_file(temp.dir / "changed.toml", R"toml(
[embeddings]
backend = "simeon"
preferred_model = "simeon-default"
embedding_dim = 64
)toml");
    yams::test::ScopedEnvVar configPathEnvironment{"YAMS_CONFIG_PATH", initialConfig.string()};
    yams::test::ScopedEnvVar configEnvironment{"YAMS_CONFIG", std::nullopt};
    yams::test::ScopedEnvVar dimensionEnvironment{"YAMS_EMBED_DIM", std::nullopt};
    yams::test::ScopedEnvVar backendEnvironment{"YAMS_EMBED_BACKEND", std::nullopt};
    yams::test::ScopedEnvVar modelEnvironment{"YAMS_PREFERRED_MODEL", std::nullopt};

    YamsCLI cli;
    cli.setDataPath(temp.dir);
    REQUIRE((cli.getResolvedEmbeddingConfig().dimension == 16U));

    {
        yams::test::ScopedEnvVar changedConfigEnvironment{"YAMS_CONFIG_PATH",
                                                          changedConfig.string()};
        const auto lifecycleResult = resolveEmbeddingDimension(&cli, temp.dir);
        const auto standaloneResult = resolveEmbeddingDimension(nullptr, temp.dir);

        CHECK((lifecycleResult.dimension == 16U));
        CHECK((lifecycleResult.source == "config"));
        CHECK((standaloneResult.dimension == 64U));
    }
}

TEST_CASE("vecutil validateVecSchema flags non-vec0 doc_embeddings schema",
          "[cli][vecutil][vec0][catch2]") {
    TempDb temp;

    sqlite3* db = nullptr;
    REQUIRE((sqlite3_open(temp.dbPath.string().c_str(), &db) == SQLITE_OK));
    exec(db, "CREATE TABLE doc_embeddings(rowid INTEGER PRIMARY KEY, embedding BLOB)");
    sqlite3_close(db);

    const auto result = validateVecSchema(temp.dbPath);
    CHECK(result.exists);
    CHECK(result.vec0Available);
    CHECK(result.schemaValid);
    CHECK_FALSE(result.usesVec0);
    CHECK((result.ddl.find("CREATE TABLE doc_embeddings") != std::string::npos));
}

TEST_CASE("vecutil getModelDimensionFromMetadata delegates to unified dim_resolver",
          "[cli][vecutil][onnx][catch2]") {
    TempDb temp;
    const auto modelDir = temp.dir / "models" / "custom-onnx-model";
    fs::create_directories(modelDir);
    yams::test::write_file(modelDir / "config.json", R"({"output_embedding_size": 512})");

    CHECK(getModelDimensionFromMetadata(temp.dir, "custom-onnx-model") ==
          std::optional<size_t>{512U});
}

TEST_CASE("vecutil getDimensionFromDb reads modern vectors table and BLOB length fallback",
          "[cli][vecutil][catch2]") {
    TempDb temp;

    sqlite3* db = nullptr;
    REQUIRE((sqlite3_open(temp.dbPath.string().c_str(), &db) == SQLITE_OK));
    exec(db, R"sql(
        CREATE TABLE vectors (
            rowid INTEGER PRIMARY KEY,
            chunk_id TEXT UNIQUE NOT NULL,
            document_hash TEXT NOT NULL,
            embedding BLOB,
            embedding_dim INTEGER,
            model_id TEXT
        )
    )sql");

    SECTION("reads positive embedding_dim while skipping NULL/zero rows") {
        exec(db, "INSERT INTO vectors (chunk_id, document_hash, embedding_dim, model_id) "
                 "VALUES ('c0', 'd0', 0, 'simeon-default'), "
                 "       ('c1', 'd1', 1024, 'simeon-config-v1:test')");
        sqlite3_close(db);

        CHECK(getDimensionFromDb(temp.dbPath) == std::optional<size_t>{1024U});
    }

    SECTION("falls back to LENGTH(embedding)/4 when embedding_dim is NULL") {
        exec(db,
             "INSERT INTO vectors (chunk_id, document_hash, embedding, embedding_dim, model_id) "
             "VALUES ('c1', 'd1', zeroblob(3072), NULL, 'all-mpnet-base-v2')");
        sqlite3_close(db);

        CHECK(getDimensionFromDb(temp.dbPath) == std::optional<size_t>{768U});
    }
}

TEST_CASE("vecutil validateVecSchema and checkVectorDb recognize modern V2 vectors schema",
          "[cli][vecutil][vec0][catch2]") {
    TempDb temp;

    sqlite3* db = nullptr;
    REQUIRE((sqlite3_open(temp.dbPath.string().c_str(), &db) == SQLITE_OK));
    REQUIRE((sqlite3_vec_init(db, nullptr, nullptr) == SQLITE_OK));
    exec(db, R"sql(
        CREATE TABLE vectors (
            rowid INTEGER PRIMARY KEY,
            chunk_id TEXT UNIQUE NOT NULL,
            document_hash TEXT NOT NULL,
            embedding BLOB,
            embedding_dim INTEGER,
            model_id TEXT
        )
    )sql");
    exec(db, "INSERT INTO vectors (chunk_id, document_hash, embedding, embedding_dim, model_id) "
             "VALUES ('c1', 'd1', zeroblob(4096), 1024, 'simeon-config-v1:test')");

    SECTION("vectors table without vec0 aux table is valid modern schema") {
        sqlite3_close(db);

        const auto validation = validateVecSchema(temp.dbPath);
        CHECK(validation.exists);
        CHECK(validation.vec0Available);
        CHECK(validation.schemaValid);
        CHECK(validation.dimension == std::optional<size_t>{1024U});

        YamsCLI cli;
        cli.setDataPath(temp.dir);
        const auto check = yams::cli::doctor::checkVectorDb(&cli);
        CHECK(check.exists);
        CHECK(check.schemaValid);
        CHECK(check.schemaType != "none");
        CHECK(check.dimension == std::optional<size_t>{1024U});
        CHECK(check.issues.empty());
    }

    SECTION("vectors table with vectors_1024_vec0 aux table reports usesVec0") {
        exec(db, "CREATE VIRTUAL TABLE vectors_1024_vec0 USING vec0(embedding float[1024])");
        sqlite3_close(db);

        const auto validation = validateVecSchema(temp.dbPath);
        CHECK(validation.exists);
        CHECK(validation.schemaValid);
        CHECK(validation.usesVec0);
        CHECK(validation.dimension == std::optional<size_t>{1024U});
    }
}

TEST_CASE("doctor::checkDimensions does not self-mask target dimension from existing DB",
          "[cli][vecutil][doctor][catch2]") {
    TempDb temp;

    sqlite3* db = nullptr;
    REQUIRE((sqlite3_open(temp.dbPath.string().c_str(), &db) == SQLITE_OK));
    exec(db, R"sql(
        CREATE TABLE vectors (
            rowid INTEGER PRIMARY KEY,
            chunk_id TEXT UNIQUE NOT NULL,
            document_hash TEXT NOT NULL,
            embedding BLOB,
            embedding_dim INTEGER,
            model_id TEXT
        )
    )sql");
    exec(db,
         "INSERT INTO vectors (chunk_id, document_hash, embedding, embedding_dim, model_id) "
         "VALUES ('c1', 'd1', zeroblob(1536), 384, 'ABIModelProvider:all-MiniLM-L6-v2:v1.2:384')");
    sqlite3_close(db);

    const auto configPath = yams::test::write_file(temp.dir / "config.toml", R"toml(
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

    YamsCLI cli;
    cli.setDataPath(temp.dir);

    const auto result = yams::cli::doctor::checkDimensions(&cli, std::nullopt);
    CHECK(result.dbReady);
    CHECK(result.dbDimension == 384U);
    CHECK(result.targetDimension == 1024U);
    CHECK(result.backend == "simeon");
    CHECK(result.spaceMismatch);
    CHECK_FALSE(result.matches);
}

TEST_CASE("doctor::checkDimensions detects same-dim foreign space mismatch",
          "[cli][vecutil][doctor][catch2]") {
    TempDb temp;

    sqlite3* db = nullptr;
    REQUIRE((sqlite3_open(temp.dbPath.string().c_str(), &db) == SQLITE_OK));
    exec(db, R"sql(
        CREATE TABLE vectors (
            rowid INTEGER PRIMARY KEY,
            chunk_id TEXT UNIQUE NOT NULL,
            document_hash TEXT NOT NULL,
            embedding BLOB,
            embedding_dim INTEGER,
            model_id TEXT
        )
    )sql");
    exec(db, "INSERT INTO vectors (chunk_id, document_hash, embedding, embedding_dim, model_id) "
             "VALUES ('c1', 'd1', zeroblob(4096), 1024, "
             "'ABIModelProvider:bge-large-en-v1.5:v1.2:1024')");
    sqlite3_close(db);

    const auto configPath = yams::test::write_file(temp.dir / "config.toml", R"toml(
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

    YamsCLI cli;
    cli.setDataPath(temp.dir);

    const auto result = yams::cli::doctor::checkDimensions(&cli, std::nullopt);
    CHECK(result.dbReady);
    CHECK(result.dbDimension == 1024U);
    CHECK(result.targetDimension == 1024U);
    CHECK(result.spaceMismatch);
    CHECK(result.foreignEmbeddingSpace ==
          std::optional<std::string>{"ABIModelProvider:bge-large-en-v1.5:v1.2:1024"});
    CHECK_FALSE(result.matches);
}

TEST_CASE("vecutil detectForeignEmbeddingSpace handles NULL/empty, bare ONNX, mixed spaces, and "
          "auto backend",
          "[cli][vecutil][space][catch2]") {
    TempDb temp;

    sqlite3* db = nullptr;
    REQUIRE((sqlite3_open(temp.dbPath.string().c_str(), &db) == SQLITE_OK));
    exec(db, R"sql(
        CREATE TABLE vectors (
            rowid INTEGER PRIMARY KEY,
            chunk_id TEXT UNIQUE NOT NULL,
            document_hash TEXT NOT NULL,
            embedding BLOB,
            embedding_dim INTEGER,
            model_id TEXT
        );
        CREATE INDEX idx_vectors_model ON vectors(model_id);
    )sql");

    SECTION("NULL and empty model_id rows return nullopt") {
        exec(db, "INSERT INTO vectors (chunk_id, document_hash, embedding_dim, model_id) "
                 "VALUES ('c1', 'd1', 1024, NULL), ('c2', 'd2', 1024, '')");
        sqlite3_close(db);

        CHECK_FALSE(
            detectForeignEmbeddingSpace(temp.dbPath, "simeon", "simeon-default").has_value());
        CHECK_FALSE(detectForeignEmbeddingSpace(temp.dbPath, "onnxruntime", "all-MiniLM-L6-v2")
                        .has_value());
    }

    SECTION("bare ONNX model name matches exact preferredModel and flags different model") {
        exec(db, "INSERT INTO vectors (chunk_id, document_hash, embedding_dim, model_id) "
                 "VALUES ('c1', 'd1', 384, 'all-MiniLM-L6-v2')");
        sqlite3_close(db);

        CHECK_FALSE(detectForeignEmbeddingSpace(temp.dbPath, "onnxruntime", "all-MiniLM-L6-v2")
                        .has_value());
        CHECK(detectForeignEmbeddingSpace(temp.dbPath, "onnxruntime", "bge-small-en-v1.5") ==
              std::optional<std::string>{"all-MiniLM-L6-v2"});
        CHECK(detectForeignEmbeddingSpace(temp.dbPath, "simeon", "simeon-default") ==
              std::optional<std::string>{"all-MiniLM-L6-v2"});
    }

    SECTION("mixed distinct model_id rows detect a lexicographically later foreign space") {
        exec(db, "INSERT INTO vectors (chunk_id, document_hash, embedding_dim, model_id) "
                 "VALUES ('c1', 'd1', 1024, 'simeon-config-v1:char_and_word:3-5:output=1024'), "
                 "       ('c2', 'd2', 1024, 'z-foreign-onnx-model')");
        sqlite3_close(db);

        CHECK(detectForeignEmbeddingSpace(temp.dbPath, "simeon", "simeon-default") ==
              std::optional<std::string>{"z-foreign-onnx-model"});
    }

    SECTION("mixed ONNX and Simeon rows detect Simeon space under onnxruntime") {
        exec(db, "INSERT INTO vectors (chunk_id, document_hash, embedding_dim, model_id) "
                 "VALUES ('c1', 'd1', 1024, 'ABIModelProvider:bge-large-en-v1.5:v1.2:1024'), "
                 "       ('c2', 'd2', 1024, 'simeon-config-v1:char_and_word:3-5:output=1024')");
        sqlite3_close(db);

        CHECK(detectForeignEmbeddingSpace(temp.dbPath, "onnxruntime", "bge-large-en-v1.5") ==
              std::optional<std::string>{"simeon-config-v1:char_and_word:3-5:output=1024"});
    }

    SECTION("backend=auto with empty preferredModel does not flag foreign space") {
        exec(db, "INSERT INTO vectors (chunk_id, document_hash, embedding_dim, model_id) "
                 "VALUES ('c1', 'd1', 1024, 'simeon-config-v1:char_and_word:3-5:output=1024')");
        sqlite3_close(db);

        CHECK_FALSE(detectForeignEmbeddingSpace(temp.dbPath, "auto", "").has_value());
    }

    SECTION("same-dim Simeon profile mismatch (simeon-v1-384 vs configurable 384) is detected in "
            "both directions") {
        const std::string config384 =
            "simeon-config-v1:char_and_word:3-5:sketch=4096:output=384:projection=fwht:l2=1";
        exec(db, "INSERT INTO vectors (chunk_id, document_hash, embedding_dim, model_id) "
                 "VALUES ('c1', 'd1', 384, 'simeon-v1-384')");
        sqlite3_close(db);

        CHECK_FALSE(
            detectForeignEmbeddingSpace(temp.dbPath, "simeon", "simeon-v1-384", "simeon-v1-384")
                .has_value());
        CHECK(detectForeignEmbeddingSpace(temp.dbPath, "simeon", "simeon-default", config384) ==
              std::optional<std::string>{"simeon-v1-384"});

        TempDb temp2;
        sqlite3* db2 = nullptr;
        REQUIRE((sqlite3_open(temp2.dbPath.string().c_str(), &db2) == SQLITE_OK));
        exec(db2, R"sql(
            CREATE TABLE vectors (
                rowid INTEGER PRIMARY KEY,
                chunk_id TEXT UNIQUE NOT NULL,
                document_hash TEXT NOT NULL,
                embedding BLOB,
                embedding_dim INTEGER,
                model_id TEXT
            );
            CREATE INDEX idx_vectors_model ON vectors(model_id);
        )sql");
        const std::string insertCfg =
            "INSERT INTO vectors (chunk_id, document_hash, embedding_dim, model_id) "
            "VALUES ('c1', 'd1', 384, '" +
            config384 + "')";
        exec(db2, insertCfg.c_str());
        sqlite3_close(db2);

        CHECK_FALSE(detectForeignEmbeddingSpace(temp2.dbPath, "simeon", "simeon-default", config384)
                        .has_value());
        CHECK(
            detectForeignEmbeddingSpace(temp2.dbPath, "simeon", "simeon-v1-384", "simeon-v1-384") ==
            std::optional<std::string>{config384});
    }

    SECTION("scans beyond 64 distinct compatible model_ids to detect a later foreign space") {
        exec(db, "BEGIN TRANSACTION");
        for (int i = 0; i < 80; ++i) {
            char buf[32];
            std::snprintf(buf, sizeof(buf), "%03d", i);
            const std::string sql =
                "INSERT INTO vectors (chunk_id, document_hash, embedding_dim, model_id) VALUES "
                "('c" +
                std::string(buf) + "', 'd" + std::string(buf) + "', 1024, 'simeon-legacy-" +
                std::string(buf) + "')";
            exec(db, sql.c_str());
        }
        exec(db, "INSERT INTO vectors (chunk_id, document_hash, embedding_dim, model_id) "
                 "VALUES ('c_foreign', 'd_foreign', 1024, 'z-foreign-onnx-model')");
        exec(db, "COMMIT");
        sqlite3_close(db);

        CHECK(detectForeignEmbeddingSpace(temp.dbPath, "simeon", "simeon-default") ==
              std::optional<std::string>{"z-foreign-onnx-model"});
    }
}

TEST_CASE("vecutil resolveSimeonProfileTarget derives exact profile dim and space identity",
          "[cli][vecutil][simeon][catch2]") {
    TempDb temp;
    yams::test::ScopedEnvVar modelEnv{"YAMS_PREFERRED_MODEL", std::nullopt};
    yams::test::ScopedEnvVar modeEnv{"YAMS_SIMEON_NGRAM_MODE", std::nullopt};
    yams::test::ScopedEnvVar minEnv{"YAMS_SIMEON_NGRAM_MIN", std::nullopt};
    yams::test::ScopedEnvVar maxEnv{"YAMS_SIMEON_NGRAM_MAX", std::nullopt};
    yams::test::ScopedEnvVar sketchEnv{"YAMS_SIMEON_SKETCH_DIM", std::nullopt};
    yams::test::ScopedEnvVar outDimEnv{"YAMS_SIMEON_OUTPUT_DIM", std::nullopt};
    yams::test::ScopedEnvVar projEnv{"YAMS_SIMEON_PROJECTION", std::nullopt};

    SECTION("preferred_model = simeon-v1-384 resolves to 384 and exact frozen identity") {
        const auto cfg = yams::test::write_file(temp.dir / "v1_model.toml", R"toml(
[embeddings]
backend = "simeon"
preferred_model = "simeon-v1-384"
)toml");
        const auto target = resolveSimeonProfileTarget(cfg);
        CHECK(target.dimension == 384U);
        CHECK(target.profileName == "simeon-v1-384");
        CHECK(target.spaceIdentity == "simeon-v1-384");
        CHECK(target.dimSource == "simeon_profile(simeon-v1-384)");
    }

    SECTION("encoder_profile = fixed_hash_384 resolves to 384 and simeon-v1-384 identity") {
        const auto cfg = yams::test::write_file(temp.dir / "fixed_hash.toml", R"toml(
[embeddings]
backend = "simeon"

[embeddings.simeon]
encoder_profile = "fixed_hash_384"
)toml");
        const auto target = resolveSimeonProfileTarget(cfg);
        CHECK(target.dimension == 384U);
        CHECK(target.profileName == "simeon-v1-384");
        CHECK(target.spaceIdentity == "simeon-v1-384");
        CHECK(target.dimSource == "simeon_profile(simeon-v1-384)");
    }

    SECTION("configurable default and normalized_v2 build exact space identities") {
        const auto defaultCfg = yams::test::write_file(temp.dir / "default.toml", R"toml(
[embeddings]
backend = "simeon"
)toml");
        const auto defTarget = resolveSimeonProfileTarget(defaultCfg);
        CHECK(defTarget.dimension == 1024U);
        CHECK(defTarget.profileName == "simeon-default");
        CHECK(defTarget.spaceIdentity ==
              "simeon-config-v1:char_and_word:3-5:sketch=4096:output=1024:projection=fwht:l2=1");
        CHECK(defTarget.dimSource == "simeon_default");

        const auto normCfg = yams::test::write_file(temp.dir / "norm.toml", R"toml(
[embeddings]
backend = "simeon"

[embeddings.simeon]
encoder_profile = "normalized_v2"
output_dim = 384
)toml");
        const auto normTarget = resolveSimeonProfileTarget(normCfg);
        CHECK(normTarget.dimension == 384U);
        CHECK(normTarget.profileName == "normalized_v2");
        CHECK(normTarget.spaceIdentity ==
              "simeon-normalized-v2:char_and_word:3-5:sketch=4096:output=384:projection=fwht:l2=1:"
              "norm=ascii_lower:scope=word_bounded:weight=sqrt_tf");
    }
}

} // namespace yams::cli::vecutil
