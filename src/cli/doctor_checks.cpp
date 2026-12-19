#include <yams/cli/daemon_helpers.h>
#include <yams/cli/doctor/plugin_trust.h>
#include <yams/cli/doctor_checks.h>
#include <yams/cli/vector_db_util.h>
#include <yams/cli/yams_cli.h>
#include <yams/config/config_helpers.h>
#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/daemon.h>
#include <yams/metadata/database.h>

// Namespace alias for vector utilities (avoid collision with yams::vector)
namespace vecutil = yams::cli::vecutil;

#include <sqlite3.h>
#include <algorithm>
#include <cstdlib>
#include <filesystem>

namespace yams::cli::doctor {

namespace fs = std::filesystem;

// ============================================================================
// Daemon Health Check
// ============================================================================

DaemonCheckResult checkDaemon(YamsCLI* cli, std::optional<daemon::StatusResponse>& cachedStatus) {
    DaemonCheckResult result;

    std::string socketPath = yams::cli::YamsCLI::resolveConfiguredDaemonSocketPath().string();

    // Check if daemon is running
    if (!cachedStatus) {
        if (!daemon::DaemonClient::isDaemonRunning(socketPath)) {
            result.issues.push_back("Daemon not running on socket: " + socketPath);
            return result;
        }
    }

    result.running = true;

    // Fetch status if not cached
    if (!cachedStatus) {
        try {
            daemon::ClientConfig cfg;
            cfg.socketPath = socketPath;
            if (cli && cli->hasExplicitDataDir()) {
                cfg.dataDir = cli->getDataPath();
            }
            cfg.requestTimeout = std::chrono::milliseconds(10000);

            auto leaseRes = acquire_cli_daemon_client_shared(cfg);
            if (!leaseRes) {
                result.issues.push_back("Failed to connect: " + leaseRes.error().message);
                return result;
            }

            auto leaseHandle = std::move(leaseRes.value());
            auto& client = **leaseHandle;

            auto statusRes =
                run_result<daemon::StatusResponse>(client.status(), std::chrono::seconds(10));
            if (!statusRes) {
                result.issues.push_back("Failed to get status: " + statusRes.error().message);
                return result;
            }

            cachedStatus = std::move(statusRes.value());
        } catch (const std::exception& e) {
            result.issues.push_back(std::string("Exception: ") + e.what());
            return result;
        }
    }

    // Extract status information
    const auto& status = cachedStatus.value();
    result.ready = status.ready;
    result.lifecycleState =
        status.lifecycleState.empty() ? status.overallStatus : status.lifecycleState;
    result.version = status.version;
    result.activeConnections = status.activeConnections;
    result.memoryMb = status.memoryUsageMb;
    result.cpuPercent = status.cpuUsagePercent;

    // Vector scoring status
    if (auto it = status.readinessStates.find("vector_embeddings_available");
        it != status.readinessStates.end()) {
        result.vectorEmbeddingsAvailable = it->second;
    }
    if (auto it = status.readinessStates.find("vector_scoring_enabled");
        it != status.readinessStates.end()) {
        result.vectorScoringEnabled = it->second;
    }

    // Worker pool info
    if (auto it = status.requestCounts.find("worker_threads"); it != status.requestCounts.end()) {
        result.workerThreads = it->second;
    }
    if (auto it = status.requestCounts.find("worker_active"); it != status.requestCounts.end()) {
        result.workerActive = it->second;
    }
    if (auto it = status.requestCounts.find("worker_queued"); it != status.requestCounts.end()) {
        result.workerQueued = it->second;
    }

    return result;
}

// ============================================================================
// Installed Models Check
// ============================================================================

ModelsCheckResult checkInstalledModels(YamsCLI* cli) {
    ModelsCheckResult result;

    const fs::path dataPath = cli ? cli->getDataPath() : yams::config::get_data_dir();
    result.currentPath = dataPath / "models";

    yams::daemon::DaemonConfig embeddingConfig;
    embeddingConfig.configFilePath = yams::config::get_config_path();
    const auto policy = yams::daemon::ConfigResolver::resolveEmbeddingConfig(embeddingConfig, {});
    result.backend = policy.backend;
    result.isTrainingFree =
        policy.isTrainingFree || (policy.backend == "simeon") ||
        ((result.backend.empty() || result.backend == "auto" || result.backend == "daemon") &&
         vecutil::isSimeonSpaceIdentity(policy.preferredModel));
    result.activeModel = policy.preferredModel;
    if (result.isTrainingFree) {
        const auto simeonTarget =
            vecutil::resolveSimeonProfileTarget(embeddingConfig.configFilePath, policy.dimension);
        if (simeonTarget.profileName != "simeon-default" || result.activeModel.empty()) {
            result.activeModel = simeonTarget.profileName;
        }
    } else if (result.backend == "onnxruntime" && result.activeModel.empty()) {
        if (auto discovered = vecutil::discoverFirstOnnxModel(dataPath)) {
            result.activeModel = *discovered;
        }
    }

    std::error_code ec;

    auto home = yams::config::getenv_optional("HOME");
    if (!home) {
        home = yams::config::getenv_optional("USERPROFILE");
    }
    if (home) {
        result.deprecatedPath = fs::path(*home) / ".yams" / "models";
        if (fs::exists(result.deprecatedPath, ec) && fs::is_directory(result.deprecatedPath, ec)) {
            for (const auto& entry : fs::directory_iterator(result.deprecatedPath, ec)) {
                if (entry.is_directory(ec) && fs::exists(entry.path() / "model.onnx", ec)) {
                    result.oldLocationCount++;
                }
            }
        }
        if (result.oldLocationCount > 0) {
            result.warnings.push_back(
                "Found " + std::to_string(result.oldLocationCount) +
                " model(s) in deprecated location: " + result.deprecatedPath.string());
            result.warnings.push_back("Models should be in: " + result.currentPath.string());
        }
    }

    if (result.backend == "onnxruntime") {
        result.onnxPluginFound = PluginTrust::findOnnxPlugin(nullptr).has_value();
        if (!result.onnxPluginFound) {
            result.warnings.push_back(
                "yams_onnx_plugin not found in plugin search or trusted directories");
        }
        if (result.activeModel.empty() || vecutil::isSimeonSpaceIdentity(result.activeModel) ||
            !fs::exists(result.currentPath / result.activeModel / "model.onnx", ec)) {
            result.activeModelMissing = true;
            if (result.activeModel.empty()) {
                result.warnings.push_back(
                    "backend is 'onnxruntime' but no ONNX model is installed under " +
                    result.currentPath.string());
            } else {
                result.warnings.push_back("active ONNX model '" + result.activeModel +
                                          "' is missing model.onnx — run 'yams model --download " +
                                          result.activeModel + "'");
            }
        }
    }

    // Scan current location
    if (!fs::exists(result.currentPath, ec) || !fs::is_directory(result.currentPath, ec)) {
        return result;
    }

    for (const auto& entry : fs::directory_iterator(result.currentPath, ec)) {
        if (!entry.is_directory(ec)) {
            continue;
        }

        const auto& dir = entry.path();
        if (!fs::exists(dir / "model.onnx", ec)) {
            continue;
        }

        ModelInfo model;
        model.name = dir.filename().string();
        model.path = dir;
        model.hasConfig = fs::exists(dir / "config.json", ec) ||
                          fs::exists(dir / "sentence_bert_config.json", ec);
        model.hasTokenizer = fs::exists(dir / "tokenizer.json", ec);

        if (auto dim = vecutil::getModelDimensionFromMetadata(dataPath, model.name)) {
            model.dimension = static_cast<int>(*dim);
            model.dimSource = "metadata";
        } else if (auto dim = vecutil::getModelDimensionHeuristic(model.name)) {
            model.dimension = static_cast<int>(*dim);
            model.dimSource = "heuristic";
        }

        // Only emit ONNX companion warnings when ONNX models are active (not under simeon).
        if (!result.isTrainingFree) {
            if (!model.hasConfig) {
                result.warnings.push_back(
                    model.name +
                    ": missing config.json - run 'yams model download --apply-config " +
                    model.name + " --force'");
            }

            if (model.name.find("nomic") != std::string::npos && !model.hasTokenizer) {
                result.warnings.push_back(model.name +
                                          ": missing tokenizer.json - run 'yams model download "
                                          "--apply-config " +
                                          model.name + " --force'");
            }
        }

        result.installed.push_back(std::move(model));
    }

    std::sort(result.installed.begin(), result.installed.end(),
              [](const ModelInfo& a, const ModelInfo& b) { return a.name < b.name; });

    return result;
}

// ============================================================================
// Vector Database Check
// ============================================================================

VectorDbCheckResult checkVectorDb(YamsCLI* cli) {
    VectorDbCheckResult result;

    result.dbPath =
        cli ? cli->getDataPath() / "vectors.db" : yams::config::get_data_dir() / "vectors.db";

    auto validation = vecutil::validateVecSchema(result.dbPath);

    result.exists = validation.exists;
    result.vec0Available = validation.vec0Available;
    result.schemaValid = validation.schemaValid;
    result.usesVec0 = validation.usesVec0;
    result.dimension = validation.dimension;

    if (!validation.error.empty()) {
        result.issues.push_back(validation.error);
    }

    // Determine schema type
    if (result.exists && validation.hasVectorsTable) {
        result.schemaType = result.usesVec0 ? "vectors+vec0" : "vectors";
    } else if (result.exists && result.usesVec0) {
        result.schemaType = "vec0";
    } else if (result.exists && result.schemaValid) {
        result.schemaType = "legacy";
        result.issues.push_back("doc_embeddings table not using vec0 virtual table");
    } else {
        result.schemaType = "none";
    }

    return result;
}

// ============================================================================
// Dimension Mismatch Check
// ============================================================================

DimensionCheckResult checkDimensions(YamsCLI* cli,
                                     const std::optional<daemon::StatusResponse>& cachedStatus) {
    DimensionCheckResult result;

    const fs::path dataPath = cli ? cli->getDataPath() : yams::config::get_data_dir();
    const fs::path dbPath = dataPath / "vectors.db";

    // Get DB status from daemon or read-only local DB inspection
    if (cachedStatus) {
        result.dbReady = cachedStatus->vectorDbReady;
        if (auto it = cachedStatus->readinessStates.find("vector_db");
            it != cachedStatus->readinessStates.end()) {
            result.dbReady = it->second;
        }
        result.dbDimension = cachedStatus->vectorDbDim;
    }
    if (result.dbDimension == 0) {
        if (auto dim = vecutil::getDimensionFromDb(dbPath)) {
            result.dbReady = true;
            result.dbDimension = *dim;
        }
    }

    // Resolve policy without dataPath so existing vectors.db never self-masks targetDimension.
    const fs::path cfgPath = yams::config::get_config_path();
    yams::daemon::DaemonConfig embeddingConfig;
    embeddingConfig.configFilePath = cfgPath;
    const auto policy = yams::daemon::ConfigResolver::resolveEmbeddingConfig(embeddingConfig, {});

    result.backend = policy.backend;
    if (result.backend == "auto" && cachedStatus && !cachedStatus->embeddingBackend.empty()) {
        result.backend = vecutil::normalizeEmbeddingBackend(cachedStatus->embeddingBackend);
    }
    result.preferredModel = policy.preferredModel;
    const bool isSimeon =
        policy.isTrainingFree || result.backend == "simeon" ||
        ((result.backend.empty() || result.backend == "auto" || result.backend == "daemon") &&
         vecutil::isSimeonSpaceIdentity(policy.preferredModel));
    std::optional<vecutil::SimeonProfileTarget> simeonTarget;
    if (isSimeon) {
        std::optional<size_t> configuredDim = policy.dimension;
        if (cachedStatus && cachedStatus->embeddingAvailable && cachedStatus->embeddingDim > 0) {
            configuredDim = cachedStatus->embeddingDim;
        }
        simeonTarget = vecutil::resolveSimeonProfileTarget(cfgPath, configuredDim);
        if (simeonTarget->profileName != "simeon-default" || result.preferredModel.empty()) {
            result.preferredModel = simeonTarget->profileName;
        }
    } else if (result.backend == "onnxruntime" && result.preferredModel.empty()) {
        if (auto discovered = vecutil::discoverFirstOnnxModel(dataPath)) {
            result.preferredModel = *discovered;
        }
    }

    // Priority 1: live daemon provider
    if (cachedStatus && cachedStatus->embeddingAvailable && cachedStatus->embeddingDim > 0) {
        result.targetDimension = cachedStatus->embeddingDim;
        result.targetSource = "daemon_provider";
    }
    // Fixed-dimension Simeon profiles (simeon-v1-384, static) take precedence over generic
    // embedding_dim keys, matching SimeonBackend::resolveEncoder().
    if (result.targetDimension == 0 && isSimeon && simeonTarget &&
        (simeonTarget->profileName == "simeon-v1-384" || simeonTarget->profileName == "static")) {
        result.targetDimension = simeonTarget->dimension;
        result.targetSource = simeonTarget->dimSource;
    }
    // Priority 2: explicit config or env dimension (never DB/sentinel)
    if (result.targetDimension == 0 && policy.dimension) {
        result.targetDimension = *policy.dimension;
        if (policy.dimensionSource == yams::daemon::EmbeddingDimensionSource::Config) {
            result.targetSource = "config";
        } else if (policy.dimensionSource == yams::daemon::EmbeddingDimensionSource::Environment) {
            result.targetSource = "env";
        } else if (auto it = policy.provenance.find("dimension"); it != policy.provenance.end()) {
            result.targetSource = it->second;
        }
    }
    // Priority 3: backend profile/default (Simeon) or ONNX model metadata/heuristic
    if (result.targetDimension == 0) {
        if (isSimeon && simeonTarget) {
            result.targetDimension = simeonTarget->dimension;
            result.targetSource = simeonTarget->dimSource;
        } else if (!result.preferredModel.empty()) {
            if (auto cfgDim =
                    vecutil::getModelDimensionFromMetadata(dataPath, result.preferredModel)) {
                result.targetDimension = *cfgDim;
                result.targetSource = "model_metadata(" + result.preferredModel + ")";
            } else if (auto heurDim = vecutil::getModelDimensionHeuristic(result.preferredModel)) {
                result.targetDimension = *heurDim;
                result.targetSource = "model_heuristic(" + result.preferredModel + ")";
            }
        }
    }

    // Check foreign embedding space (same-dim cross-backend/cross-model/cross-profile mismatch)
    const std::string expectedSimeonSpace =
        (isSimeon && simeonTarget) ? simeonTarget->spaceIdentity : std::string{};
    if (auto foreign = vecutil::detectForeignEmbeddingSpace(
            dbPath, result.backend, result.preferredModel, expectedSimeonSpace)) {
        result.foreignEmbeddingSpace = std::move(*foreign);
        result.spaceMismatch = true;
    }

    // Check for mismatch
    if (result.dbReady && result.targetDimension > 0) {
        const bool dimMatches = (result.dbDimension == result.targetDimension);
        result.matches = dimMatches && !result.spaceMismatch;

        if (!dimMatches) {
            result.recommendations.push_back("DB has " + std::to_string(result.dbDimension) +
                                             "-dim vectors but target requires " +
                                             std::to_string(result.targetDimension) + "-dim");
            result.recommendations.push_back("Option 1: Change model/config to match database (" +
                                             std::to_string(result.dbDimension) + "-dim)");
            result.recommendations.push_back(
                "Option 2: Recreate vector database with 'yams doctor --recreate-vectors'");
        }
        if (result.spaceMismatch && result.foreignEmbeddingSpace) {
            result.recommendations.push_back(
                "Embedding space mismatch: vectors.db contains '" + *result.foreignEmbeddingSpace +
                "' vectors while active backend is '" + result.backend + "'");
            result.recommendations.push_back(
                "Run 'yams doctor --recreate-vectors --stop-daemon && yams repair --embeddings "
                "--force' or switch embeddings.backend to match the stored vectors");
        }
    } else if (!result.dbReady) {
        result.recommendations.push_back(
            "Vector database not ready - will be created on first use");
    }

    return result;
}

// ============================================================================
// Knowledge Graph Check
// ============================================================================

KnowledgeGraphCheckResult checkKnowledgeGraph(YamsCLI* cli) {
    KnowledgeGraphCheckResult result;

    if (!cli) {
        result.issues.push_back("CLI context unavailable");
        return result;
    }

    try {
        auto db = cli->getDatabase();
        if (!db || !db->isOpen()) {
            result.issues.push_back("Database not available");
            return result;
        }

        result.available = true;

        auto countTable = [&](const char* sql) -> int64_t {
            auto stmtRes = db->prepare(sql);
            if (!stmtRes) {
                return -1;
            }
            auto stmt = std::move(stmtRes).value();
            auto stepRes = stmt.step();
            if (stepRes && stepRes.value()) {
                return stmt.getInt64(0);
            }
            return -1;
        };

        result.nodeCount = countTable("SELECT COUNT(1) FROM kg_nodes");
        result.edgeCount = countTable("SELECT COUNT(1) FROM kg_edges");
        result.aliasCount = countTable("SELECT COUNT(1) FROM kg_aliases");
        result.embeddingCount = countTable("SELECT COUNT(1) FROM kg_node_embeddings");
        result.docEntityCount = countTable("SELECT COUNT(1) FROM doc_entities");

        result.isEmpty = (result.nodeCount <= 0 && result.docEntityCount <= 0);

        if (result.isEmpty) {
            result.issues.push_back("Knowledge graph empty - run 'yams doctor repair --graph' to "
                                    "build from tags/metadata");
        }

    } catch (const std::exception& e) {
        result.issues.push_back(std::string("Exception: ") + e.what());
    }

    return result;
}

// ============================================================================
// Database Migration Check
// ============================================================================

} // namespace yams::cli::doctor
