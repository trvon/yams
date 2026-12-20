#include <yams/cli/vector_db_util.h>
#include <yams/cli/yams_cli.h>
#include <yams/common/fs_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/config/detail/config_parse_utils.h>
#include <yams/config/static_embedding_table.h>
#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/daemon.h>
#include <yams/vector/dim_resolver.h>
#include <yams/vector/embedding_generator.h>
#include <yams/vector/simeon_embedding_backend.h>

#include <sqlite3.h>
#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <algorithm>
#include <array>
#include <cctype>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <map>
#include <vector>

// Forward declare sqlite3_vec_init for vec0 module initialization
extern "C" int sqlite3_vec_init(sqlite3* db, char** pzErrMsg, const sqlite3_api_routines* pApi);

namespace yams::cli::vecutil {

namespace fs = std::filesystem;

namespace {

std::string toLowerCopy(std::string_view input) {
    std::string out(input);
    std::transform(out.begin(), out.end(), out.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return out;
}

bool advancesBinaryOrder(std::string_view prev, std::string_view next) {
    const size_t minLen = std::min(prev.size(), next.size());
    if (minLen > 0) {
        const int cmp = std::memcmp(prev.data(), next.data(), minLen);
        if (cmp != 0) {
            return cmp < 0;
        }
    }
    return prev.size() < next.size();
}

bool isVersionedSimeonSpaceIdentity(std::string_view identity) {
    if (identity.empty()) {
        return false;
    }
    const std::string lowered = toLowerCopy(identity);
    return lowered == "simeon-v1-384" || lowered.rfind("simeon-config-v1:", 0) == 0 ||
           lowered.rfind("simeon-normalized-v2:", 0) == 0 ||
           lowered.rfind("simeon-static-v1:", 0) == 0;
}

bool simeonSpaceMatchesExpected(std::string_view storedModelId,
                                std::string_view expectedSimeonSpace) {
    if (!isSimeonSpaceIdentity(storedModelId)) {
        return false;
    }
    if (expectedSimeonSpace.empty() || !isVersionedSimeonSpaceIdentity(storedModelId)) {
        return true;
    }
    return toLowerCopy(storedModelId) == toLowerCopy(expectedSimeonSpace);
}

std::optional<size_t> parseVec0FloatDimFromDdl(std::string_view ddl) {
    const auto pos = ddl.find("float[");
    if (pos == std::string_view::npos) {
        return std::nullopt;
    }
    const auto end = ddl.find(']', pos);
    if (end == std::string_view::npos || end <= pos + 6) {
        return std::nullopt;
    }
    const std::string num(ddl.substr(pos + 6, end - (pos + 6)));
    try {
        const auto parsed = static_cast<size_t>(std::stoul(num));
        if (parsed > 0) {
            return parsed;
        }
    } catch (...) {
        spdlog::debug("Unable to parse vector DDL dimension '{}'", num);
    }
    return std::nullopt;
}

std::optional<size_t> readDimensionFromOpenDb(sqlite3* db) {
    if (!db) {
        return std::nullopt;
    }

    sqlite3_stmt* stmt = nullptr;

    // 1. Modern V2+ schema: positive embedding_dim column
    const char* sqlDim =
        "SELECT embedding_dim FROM vectors WHERE embedding_dim IS NOT NULL AND embedding_dim > 0 "
        "LIMIT 1";
    if (sqlite3_prepare_v2(db, sqlDim, -1, &stmt, nullptr) == SQLITE_OK) {
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            const auto dim = sqlite3_column_int64(stmt, 0);
            if (dim > 0) {
                sqlite3_finalize(stmt);
                return static_cast<size_t>(dim);
            }
        }
        sqlite3_finalize(stmt);
    }

    // 2. Fallback: infer from float32 BLOB length in vectors table
    const char* sqlBlob =
        "SELECT LENGTH(embedding) / 4 FROM vectors "
        "WHERE embedding IS NOT NULL AND LENGTH(embedding) >= 4 AND (LENGTH(embedding) % 4) = 0 "
        "LIMIT 1";
    if (sqlite3_prepare_v2(db, sqlBlob, -1, &stmt, nullptr) == SQLITE_OK) {
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            const auto dim = sqlite3_column_int64(stmt, 0);
            if (dim > 0) {
                sqlite3_finalize(stmt);
                return static_cast<size_t>(dim);
            }
        }
        sqlite3_finalize(stmt);
    }

    // 3. Legacy V1 fallback: doc_embeddings DDL float[N]
    const char* sqlLegacy = "SELECT sql FROM sqlite_master WHERE name='doc_embeddings' LIMIT 1";
    if (sqlite3_prepare_v2(db, sqlLegacy, -1, &stmt, nullptr) == SQLITE_OK) {
        std::optional<size_t> legacyDim;
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            if (const unsigned char* txt = sqlite3_column_text(stmt, 0)) {
                legacyDim = parseVec0FloatDimFromDdl(reinterpret_cast<const char*>(txt));
            }
        }
        sqlite3_finalize(stmt);
        if (legacyDim) {
            return legacyDim;
        }
    }

    return std::nullopt;
}

} // namespace

// ============================================================================
// Dimension Resolution
// ============================================================================

std::optional<size_t> getDimensionFromDb(const fs::path& dbPath) {
    std::error_code ec;
    if (dbPath.empty() || !fs::exists(dbPath, ec) || ec) {
        return std::nullopt;
    }

    sqlite3* db = nullptr;
    if (sqlite3_open_v2(dbPath.string().c_str(), &db, SQLITE_OPEN_READONLY, nullptr) != SQLITE_OK) {
        if (db) {
            sqlite3_close(db);
        }
        return std::nullopt;
    }

    auto result = readDimensionFromOpenDb(db);
    sqlite3_close(db);
    return result;
}

std::optional<size_t> getModelDimensionFromMetadata(const fs::path& dataDir,
                                                    const std::string& modelName) {
    if (modelName.empty()) {
        return std::nullopt;
    }
    return yams::vector::dimres::dim_from_model_config(dataDir / "models" / modelName);
}

std::optional<size_t> getModelDimensionHeuristic(const std::string& modelName) {
    // Use centralized dim_from_model_name for consistency
    return yams::vector::dimres::dim_from_model_name(modelName);
}

std::string normalizeEmbeddingBackend(std::string_view raw) {
    std::string lowered = toLowerCopy(raw);
    if (lowered.rfind("plugin:", 0) == 0) {
        lowered = lowered.substr(7);
    }
    if (lowered == "simeon" || lowered == "simeonmodelprovider") {
        return "simeon";
    }
    if (lowered == "onnx" || lowered == "onnxruntime" || lowered == "onnx-runtime" ||
        lowered == "ort" || lowered == "local_onnx" || lowered == "abimodelprovider") {
        return "onnxruntime";
    }
    if (lowered == "hybrid" || lowered == "local") {
        return "daemon";
    }
    return lowered;
}

bool isSimeonSpaceIdentity(std::string_view identity) {
    if (identity.empty()) {
        return false;
    }
    const std::string lowered = toLowerCopy(identity);
    return lowered == "simeon" || lowered.rfind("simeon-", 0) == 0 ||
           lowered.rfind("simeon:", 0) == 0 || lowered.rfind("simeon_", 0) == 0;
}

bool modelSpaceMatchesOnnxModel(std::string_view storedModelId, std::string_view modelName) {
    if (storedModelId.empty() || isSimeonSpaceIdentity(storedModelId)) {
        return false;
    }
    if (modelName.empty()) {
        return true;
    }
    const std::string storedLower = toLowerCopy(storedModelId);
    const std::string modelLower = toLowerCopy(modelName);
    if (storedLower == modelLower) {
        return true;
    }
    // Match provider-qualified space identity: "<Provider>:<modelName>:<version>:<dim>"
    const auto firstColon = storedLower.find(':');
    if (firstColon != std::string::npos) {
        const auto secondColon = storedLower.find(':', firstColon + 1);
        const std::string_view embeddedModel =
            (secondColon == std::string::npos)
                ? std::string_view(storedLower).substr(firstColon + 1)
                : std::string_view(storedLower)
                      .substr(firstColon + 1, secondColon - firstColon - 1);
        if (embeddedModel == modelLower) {
            return true;
        }
    }
    return false;
}

SimeonProfileTarget resolveSimeonProfileTarget(const fs::path& configPath,
                                               std::optional<size_t> configuredDim) {
    std::map<std::string, std::string> kv;
    std::error_code ec;
    if (!configPath.empty() && fs::exists(configPath, ec) && !ec) {
        try {
            kv = yams::config::parse_simple_toml(configPath);
        } catch (const std::exception& e) {
            spdlog::debug("Unable to read config '{}' for Simeon profile resolution: {}",
                          configPath.string(), e.what());
        }
    }

    auto readStr = [&](const char* key) -> std::optional<std::string> {
        auto it = kv.find(key);
        if (it == kv.end()) {
            return std::nullopt;
        }
        std::string val = it->second;
        yams::config::trim(val);
        if (val.empty()) {
            return std::nullopt;
        }
        return val;
    };
    auto readU32 = [&](const char* key) -> std::optional<std::uint32_t> {
        if (auto raw = readStr(key)) {
            return yams::config::detail::parseUnsignedIntegral<std::uint32_t>(*raw);
        }
        return std::nullopt;
    };
    auto readBool = [&](const char* key) -> std::optional<bool> {
        if (auto raw = readStr(key)) {
            return yams::config::detail::parseTomlBool(*raw);
        }
        return std::nullopt;
    };

    std::optional<std::string> encoderProfile = readStr("embeddings.simeon.encoder_profile");
    std::optional<std::string> rawPreferredModel = readStr("embeddings.preferred_model");
    if (!rawPreferredModel) {
        rawPreferredModel = readStr("embeddings.runtime.preferred_model");
    }
    if (auto envModel = yams::config::getenv_nonempty("YAMS_PREFERRED_MODEL")) {
        rawPreferredModel = std::move(envModel);
    }

    std::optional<std::string> ngramMode = readStr("embeddings.simeon.ngram_mode");
    std::optional<std::uint32_t> ngramMin = readU32("embeddings.simeon.ngram_min");
    std::optional<std::uint32_t> ngramMax = readU32("embeddings.simeon.ngram_max");
    std::optional<std::uint32_t> sketchDim = readU32("embeddings.simeon.sketch_dim");
    std::optional<std::uint32_t> outputDim = readU32("embeddings.simeon.output_dim");
    std::optional<std::string> projection = readStr("embeddings.simeon.projection");
    std::optional<bool> l2Normalize = readBool("embeddings.simeon.l2_normalize");
    std::optional<std::string> staticTable = readStr("embeddings.simeon.static_table");
    if (!staticTable) {
        staticTable = readStr("embeddings.simeon.static_table_path");
    }
    std::optional<std::string> textNormalization = readStr("embeddings.simeon.text_normalization");
    std::optional<std::string> charNgramScope = readStr("embeddings.simeon.char_ngram_scope");
    std::optional<std::string> featureWeighting = readStr("embeddings.simeon.feature_weighting");

    if (auto v = yams::config::getenv_nonempty("YAMS_SIMEON_NGRAM_MODE")) {
        ngramMode = std::move(v);
    }
    if (auto v = yams::config::read_env_u32("YAMS_SIMEON_NGRAM_MIN").value) {
        ngramMin = v;
    }
    if (auto v = yams::config::read_env_u32("YAMS_SIMEON_NGRAM_MAX").value) {
        ngramMax = v;
    }
    if (auto v = yams::config::read_env_u32("YAMS_SIMEON_SKETCH_DIM").value) {
        sketchDim = v;
    }
    if (auto v = yams::config::read_env_u32("YAMS_SIMEON_OUTPUT_DIM").value) {
        outputDim = v;
    }
    if (auto v = yams::config::getenv_nonempty("YAMS_SIMEON_PROJECTION")) {
        projection = std::move(v);
    }

    const std::string profileLower = encoderProfile ? toLowerCopy(*encoderProfile) : std::string{};
    const std::string modelLower =
        rawPreferredModel ? toLowerCopy(*rawPreferredModel) : std::string{};

    if (profileLower == "fixed_hash_384" || profileLower == "simeon-v1-384" ||
        modelLower == "simeon-v1-384") {
        SimeonProfileTarget target;
        target.dimension = 384;
        target.profileName = "simeon-v1-384";
        target.spaceIdentity = "simeon-v1-384";
        target.dimSource = "simeon_profile(simeon-v1-384)";
        return target;
    }

    if (profileLower.empty() || profileLower == "static") {
        std::optional<fs::path> configuredTable;
        if (staticTable) {
            configuredTable = fs::path(*staticTable);
        }
        if (auto tablePath = yams::config::findStaticEmbeddingTable(configuredTable, {})) {
            const std::string identity = yams::vector::staticEmbeddingSpaceIdentity(*tablePath);
            if (!identity.empty()) {
                SimeonProfileTarget target;
                target.dimension = configuredDim.value_or(1024U);
                target.profileName = "static";
                target.spaceIdentity = identity;
                target.dimSource = "simeon_profile(static)";
                const auto dimPos = identity.rfind(":dim=");
                if (dimPos != std::string::npos) {
                    if (auto parsed = yams::config::detail::parseUnsignedIntegral<size_t>(
                            std::string_view(identity).substr(dimPos + 5));
                        parsed && *parsed > 0) {
                        target.dimension = *parsed;
                    }
                }
                return target;
            }
        }
    }

    const bool isNormalizedV2 =
        (profileLower == "normalized_v2" || profileLower == "scientific_hash");

    auto canonicalNgramMode = [](const std::optional<std::string>& raw) -> const char* {
        if (!raw) {
            return "char_and_word";
        }
        const std::string s = toLowerCopy(*raw);
        if (s == "char") {
            return "char";
        }
        if (s == "word") {
            return "word";
        }
        return "char_and_word";
    };

    auto canonicalProjection = [](const std::optional<std::string>& raw) -> const char* {
        if (!raw) {
            return "fwht";
        }
        const std::string s = toLowerCopy(*raw);
        if (s == "none") {
            return "none";
        }
        if (s == "sparse_jl" || s == "sparse-jl") {
            return "sparse_jl";
        }
        if (s == "fwht" || s == "hadamard") {
            return "fwht";
        }
        if (s == "dense_gaussian" || s == "gaussian") {
            return "dense_gaussian";
        }
        if (s == "very_sparse") {
            return "very_sparse";
        }
        if (s == "achlioptas_sparse" || s == "achlioptas") {
            return "achlioptas_sparse";
        }
        return "fwht";
    };

    const std::uint32_t effNgramMin = ngramMin.value_or(3U);
    const std::uint32_t effNgramMax = ngramMax.value_or(5U);
    const std::uint32_t effSketchDim = sketchDim.value_or(4096U);
    const size_t effOutputDim = configuredDim.value_or(
        (outputDim && *outputDim > 0) ? static_cast<size_t>(*outputDim) : 1024U);
    const bool effL2 = l2Normalize.value_or(true);

    std::string normLabel = isNormalizedV2 ? "ascii_lower" : "none";
    if (textNormalization) {
        const std::string s = toLowerCopy(*textNormalization);
        if (s == "ascii_lower" || s == "none") {
            normLabel = s;
        }
    }
    std::string scopeLabel = isNormalizedV2 ? "word_bounded" : "text";
    if (charNgramScope) {
        const std::string s = toLowerCopy(*charNgramScope);
        if (s == "word_bounded" || s == "text") {
            scopeLabel = s;
        }
    }
    std::string weightLabel = isNormalizedV2 ? "sqrt_tf" : "raw";
    if (featureWeighting) {
        const std::string s = toLowerCopy(*featureWeighting);
        if (s == "sqrt_tf" || s == "raw") {
            weightLabel = s;
        }
    }

    const bool hasNormalization =
        (normLabel != "none" || scopeLabel != "text" || weightLabel != "raw");

    std::string identity = hasNormalization ? "simeon-normalized-v2:" : "simeon-config-v1:";
    identity += canonicalNgramMode(ngramMode);
    identity += ':';
    identity += std::to_string(effNgramMin);
    identity += '-';
    identity += std::to_string(effNgramMax);
    identity += ":sketch=";
    identity += std::to_string(effSketchDim);
    identity += ":output=";
    identity += std::to_string(effOutputDim);
    identity += ":projection=";
    identity += canonicalProjection(projection);
    identity += ":l2=";
    identity += effL2 ? '1' : '0';
    if (hasNormalization) {
        identity += ":norm=" + normLabel;
        identity += ":scope=" + scopeLabel;
        identity += ":weight=" + weightLabel;
    }

    SimeonProfileTarget target;
    target.dimension = effOutputDim;
    target.profileName = isNormalizedV2 ? profileLower : std::string{"simeon-default"};
    target.spaceIdentity = std::move(identity);
    target.dimSource = (outputDim && *outputDim > 0 && !configuredDim)
                           ? "simeon_profile(output_dim)"
                           : "simeon_default";
    return target;
}

std::optional<std::string> discoverFirstOnnxModel(const fs::path& dataDir) {
    std::error_code ec;
    const fs::path modelsDir = dataDir / "models";
    if (dataDir.empty() || !fs::exists(modelsDir, ec) || !fs::is_directory(modelsDir, ec)) {
        return std::nullopt;
    }
    std::vector<std::string> names;
    for (const auto& entry : fs::directory_iterator(modelsDir, ec)) {
        if (entry.is_directory(ec) && fs::exists(entry.path() / "model.onnx", ec)) {
            names.push_back(entry.path().filename().string());
        }
    }
    if (names.empty()) {
        return std::nullopt;
    }
    std::sort(names.begin(), names.end());
    return names.front();
}

std::optional<std::string> peekEmbeddingSpaceFromDb(const fs::path& dbPath) {
    std::error_code ec;
    if (dbPath.empty() || !fs::exists(dbPath, ec) || ec) {
        return std::nullopt;
    }

    sqlite3* db = nullptr;
    if (sqlite3_open_v2(dbPath.string().c_str(), &db, SQLITE_OPEN_READONLY, nullptr) != SQLITE_OK) {
        if (db) {
            sqlite3_close(db);
        }
        return std::nullopt;
    }

    const char* sql =
        "SELECT model_id FROM vectors WHERE model_id IS NOT NULL AND model_id != '' LIMIT 1";
    sqlite3_stmt* stmt = nullptr;
    std::optional<std::string> space;
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr) == SQLITE_OK) {
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            const unsigned char* txt = sqlite3_column_text(stmt, 0);
            const int len = sqlite3_column_bytes(stmt, 0);
            if (txt && len > 0) {
                space.emplace(reinterpret_cast<const char*>(txt), static_cast<size_t>(len));
            }
        }
        sqlite3_finalize(stmt);
    }

    sqlite3_close(db);
    return space;
}

std::optional<std::string>
detectForeignEmbeddingSpace(const fs::path& dbPath, const std::string& backend,
                            const std::string& preferredModel,
                            const std::string& expectedSimeonSpaceIdentity) {
    std::error_code ec;
    if (dbPath.empty() || !fs::exists(dbPath, ec) || ec) {
        return std::nullopt;
    }

    const std::string normBackend = normalizeEmbeddingBackend(backend);
    const bool expectSimeon =
        normBackend == "simeon" ||
        ((normBackend.empty() || normBackend == "auto" || normBackend == "daemon") &&
         isSimeonSpaceIdentity(preferredModel));
    const bool expectOnnx =
        normBackend == "onnxruntime" ||
        ((normBackend.empty() || normBackend == "auto" || normBackend == "daemon") &&
         !preferredModel.empty() && !isSimeonSpaceIdentity(preferredModel));

    if (!expectSimeon && !expectOnnx) {
        return std::nullopt;
    }

    const std::string effectiveExpectedSimeon =
        !expectedSimeonSpaceIdentity.empty()
            ? expectedSimeonSpaceIdentity
            : (isVersionedSimeonSpaceIdentity(preferredModel) ? preferredModel : std::string{});

    sqlite3* db = nullptr;
    if (sqlite3_open_v2(dbPath.string().c_str(), &db, SQLITE_OPEN_READONLY, nullptr) != SQLITE_OK) {
        if (db) {
            sqlite3_close(db);
        }
        return std::nullopt;
    }

    // Walk all distinct non-empty model_id values via idx_vectors_model (O(K log N), no full scan).
    const char* sql = "SELECT model_id FROM vectors WHERE model_id > ?1 ORDER BY model_id LIMIT 1";
    sqlite3_stmt* stmt = nullptr;
    std::optional<std::string> foreign;
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr) == SQLITE_OK) {
        std::string cursor;
        for (;;) {
            sqlite3_reset(stmt);
            sqlite3_clear_bindings(stmt);
            sqlite3_bind_text(stmt, 1, cursor.c_str(), static_cast<int>(cursor.size()),
                              SQLITE_TRANSIENT);
            if (sqlite3_step(stmt) != SQLITE_ROW) {
                break;
            }
            const unsigned char* txt = sqlite3_column_text(stmt, 0);
            const int len = sqlite3_column_bytes(stmt, 0);
            if (!txt || len <= 0) {
                break;
            }
            std::string stored(reinterpret_cast<const char*>(txt), static_cast<size_t>(len));
            if (!advancesBinaryOrder(cursor, stored)) {
                break;
            }
            const bool compatible =
                expectSimeon ? simeonSpaceMatchesExpected(stored, effectiveExpectedSimeon)
                             : modelSpaceMatchesOnnxModel(stored, preferredModel);
            if (!compatible) {
                foreign = std::move(stored);
                break;
            }
            cursor = std::move(stored);
        }
        sqlite3_finalize(stmt);
    }

    sqlite3_close(db);
    return foreign;
}

DimensionResolution resolveEmbeddingDimension(YamsCLI* cli, const fs::path& dataPath) {
    const auto policy = [&]() {
        if (cli) {
            return cli->getResolvedEmbeddingConfig();
        }
        yams::daemon::DaemonConfig daemonConfig;
        daemonConfig.configFilePath = yams::config::get_config_path();
        return yams::daemon::ConfigResolver::resolveEmbeddingConfig(daemonConfig, dataPath);
    }();

    const auto sourceName = [](yams::daemon::EmbeddingDimensionSource source) {
        switch (source) {
            case yams::daemon::EmbeddingDimensionSource::ExistingDatabase:
                return "db";
            case yams::daemon::EmbeddingDimensionSource::Sentinel:
                return "sentinel";
            case yams::daemon::EmbeddingDimensionSource::Config:
                return "config";
            case yams::daemon::EmbeddingDimensionSource::Environment:
                return "env";
            case yams::daemon::EmbeddingDimensionSource::ModelConfig:
                return "model_config";
            case yams::daemon::EmbeddingDimensionSource::ModelName:
                return "model";
            case yams::daemon::EmbeddingDimensionSource::Unresolved:
                return "unknown";
        }
        return "unknown";
    };

    const bool modelDerived =
        policy.dimensionSource == yams::daemon::EmbeddingDimensionSource::ModelConfig ||
        policy.dimensionSource == yams::daemon::EmbeddingDimensionSource::ModelName;
    if (policy.dimension && !modelDerived) {
        return DimensionResolution{*policy.dimension, sourceName(policy.dimensionSource)};
    }

    // A live generator remains authoritative over model-name/config heuristics.
    if (cli) {
        try {
            if (const auto generator = cli->getEmbeddingGenerator()) {
                const auto dimension = generator->getEmbeddingDimension();
                if (dimension > 0) {
                    return DimensionResolution{dimension, "generator"};
                }
            }
        } catch (const std::exception& error) {
            spdlog::debug("CLI embedding generator dimension probe failed: {}", error.what());
        } catch (...) {
            spdlog::debug("CLI embedding generator dimension probe failed: unknown error");
        }
    }

    if (policy.dimension) {
        return DimensionResolution{*policy.dimension, sourceName(policy.dimensionSource)};
    }
    return DimensionResolution{0, "unknown"};
}

// ============================================================================
// Vec0 Module and Schema Validation
// ============================================================================

bool isVec0Available(sqlite3* db) {
    if (!db) {
        return false;
    }

    const char* sql = "SELECT 1 FROM pragma_module_list WHERE name='vec0'";
    sqlite3_stmt* stmt = nullptr;
    bool available = false;

    if (sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr) == SQLITE_OK) {
        available = (sqlite3_step(stmt) == SQLITE_ROW);
        sqlite3_finalize(stmt);
    }

    return available;
}

Result<void> initVecModule(sqlite3* db) {
    if (!db) {
        return Error{ErrorCode::InvalidArgument, "Null database handle"};
    }

    char* errMsg = nullptr;
    int rc = sqlite3_vec_init(db, &errMsg, nullptr);
    if (rc != SQLITE_OK) {
        std::string msg = errMsg ? errMsg : "Unknown error";
        if (errMsg) {
            sqlite3_free(errMsg);
        }
        return Error{ErrorCode::DatabaseError, "Failed to initialize vec0: " + msg};
    }

    return Result<void>();
}

SchemaValidation validateVecSchema(const fs::path& dbPath) {
    SchemaValidation result;

    std::error_code ec;
    if (!fs::exists(dbPath, ec) || ec) {
        result.error = "Database file does not exist";
        return result;
    }
    result.exists = true;

    sqlite3* db = nullptr;
    int rc = sqlite3_open_v2(dbPath.string().c_str(), &db, SQLITE_OPEN_READONLY, nullptr);
    if (rc != SQLITE_OK) {
        result.error =
            "Failed to open database: " + std::string(db ? sqlite3_errmsg(db) : "out of memory");
        if (db) {
            sqlite3_close(db);
        }
        return result;
    }

    // Initialize vec0 module
    char* errMsg = nullptr;
    rc = sqlite3_vec_init(db, &errMsg, nullptr);
    if (rc != SQLITE_OK) {
        result.error = "Failed to initialize vec0: " + std::string(errMsg ? errMsg : "unknown");
        if (errMsg) {
            sqlite3_free(errMsg);
        }
        sqlite3_close(db);
        return result;
    }

    // Check if vec0 module is available
    result.vec0Available = isVec0Available(db);
    if (!result.vec0Available) {
        result.error = "vec0 module not available after initialization";
        sqlite3_close(db);
        return result;
    }

    sqlite3_stmt* stmt = nullptr;

    // 1. Check modern V2+ `vectors` table first
    const char* vectorsSql =
        "SELECT sql FROM sqlite_master WHERE name='vectors' AND type='table' LIMIT 1";
    if (sqlite3_prepare_v2(db, vectorsSql, -1, &stmt, nullptr) == SQLITE_OK) {
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            if (const unsigned char* txt = sqlite3_column_text(stmt, 0)) {
                result.ddl = reinterpret_cast<const char*>(txt);
                result.hasVectorsTable = true;
                result.schemaValid = true;
            }
        }
        sqlite3_finalize(stmt);
    }

    if (result.hasVectorsTable) {
        result.dimension = readDimensionFromOpenDb(db);

        // Detect vec0 auxiliary index tables (vectors_<dim>_vec0 or vec0_*)
        const char* auxSql =
            "SELECT sql FROM sqlite_master WHERE type='table' "
            "AND (name LIKE 'vectors\\_%\\_vec0' ESCAPE '\\' OR name LIKE 'vec0\\_%' ESCAPE '\\') "
            "AND sql LIKE '%USING vec0%' LIMIT 1";
        if (sqlite3_prepare_v2(db, auxSql, -1, &stmt, nullptr) == SQLITE_OK) {
            if (sqlite3_step(stmt) == SQLITE_ROW) {
                result.usesVec0 = true;
                if (!result.dimension) {
                    if (const unsigned char* txt = sqlite3_column_text(stmt, 0)) {
                        result.dimension =
                            parseVec0FloatDimFromDdl(reinterpret_cast<const char*>(txt));
                    }
                }
            }
            sqlite3_finalize(stmt);
        }

        sqlite3_close(db);
        return result;
    }

    // 2. Fallback: legacy V1 `doc_embeddings` table schema
    const char* legacySql =
        "SELECT sql FROM sqlite_master WHERE name='doc_embeddings' AND type='table' LIMIT 1";
    if (sqlite3_prepare_v2(db, legacySql, -1, &stmt, nullptr) == SQLITE_OK) {
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            if (const unsigned char* txt = sqlite3_column_text(stmt, 0)) {
                result.ddl = reinterpret_cast<const char*>(txt);
                result.schemaValid = true;
                result.usesVec0 = (result.ddl.find("USING vec0") != std::string::npos);
                result.dimension = parseVec0FloatDimFromDdl(result.ddl);
            }
        }
        sqlite3_finalize(stmt);
    }

    sqlite3_close(db);
    return result;
}

// ============================================================================
// Database File Operations
// ============================================================================

void writeVectorSentinel(const fs::path& dataDir, size_t dim) {
    try {
        nlohmann::json sentinel;
        sentinel["embedding_dim"] = dim;
        sentinel["schema"] = "vec0";
        sentinel["schema_version"] = 1;
        sentinel["updated"] = static_cast<int64_t>(std::time(nullptr));

        fs::path sentinelPath = dataDir / "vectors_sentinel.json";
        std::ofstream out(sentinelPath);
        out << sentinel.dump(2);
    } catch (...) {
        spdlog::debug("Unable to write vector sentinel under '{}': unknown error",
                      dataDir.string());
    }
}

} // namespace yams::cli::vecutil
