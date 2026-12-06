#include <yams/cli/doctor/doctor_context.h>
#include <yams/cli/doctor/repairs/vector_fix.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/vector_db_util.h>
#include <yams/cli/yams_cli.h>
#include <yams/config/config_helpers.h>
#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/daemon.h>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <filesystem>
#include <thread>
#include <vector>

namespace yams::cli::doctor {

VectorFixRepair::VectorFixRepair(YamsCLI* cli) : cli_(cli) {}

VectorFixRepair::Result VectorFixRepair::execute(const DoctorContext& ctx) {
    namespace fs = std::filesystem;
    Result r;

    if (!cli_) {
        r.error = "CLI context unavailable";
        return r;
    }

    const fs::path dataPath = cli_->getDataPath();
    const fs::path vecDbPath = dataPath / "vectors.db";
    const fs::path configPath = ctx.configPath();

    // Step 1: Read DB dimension (read-only via vecutil)
    const std::optional<size_t> dbDim = vecutil::getDimensionFromDb(vecDbPath);
    if (!dbDim) {
        r.error = "No vectors.db found or no vectors stored yet";
        return r;
    }
    r.dbDim = dbDim;

    // Step 2: Resolve effective backend/model/dim from config WITHOUT dataPath so existing
    // vectors.db cannot self-mask the configured target dimension.
    yams::daemon::DaemonConfig embeddingConfig;
    embeddingConfig.configFilePath = configPath;
    const auto policy = yams::daemon::ConfigResolver::resolveEmbeddingConfig(embeddingConfig, {});

    r.backend = policy.backend;
    const bool isSimeon = policy.isTrainingFree || r.backend == "simeon" ||
                          ((r.backend.empty() || r.backend == "auto" || r.backend == "daemon") &&
                           vecutil::isSimeonSpaceIdentity(policy.preferredModel));

    if (isSimeon) {
        const auto simeonTarget = vecutil::resolveSimeonProfileTarget(configPath, policy.dimension);
        r.modelName = simeonTarget.profileName;
        r.modelDim = simeonTarget.dimension;
        const bool fixedDimProfile =
            (simeonTarget.profileName == "simeon-v1-384" || simeonTarget.profileName == "static");

        // Under Simeon, NEVER scan models/*/model.onnx or overwrite preferred_model with an ONNX
        // model name. Check foreign embedding space (including Simeon profile mismatches) first.
        // When configurable Simeon dims differ, validate against the space that output_dim=*dbDim
        // would produce so we still catch ONNX or fixed-profile DBs instead of mutating config.
        const std::string expectedSpaceForCheck =
            (*r.modelDim == *dbDim || fixedDimProfile)
                ? simeonTarget.spaceIdentity
                : vecutil::resolveSimeonProfileTarget(configPath, dbDim).spaceIdentity;
        if (auto foreign = vecutil::detectForeignEmbeddingSpace(vecDbPath, "simeon", r.modelName,
                                                                expectedSpaceForCheck)) {
            r.foreignEmbeddingSpace = *foreign;
            r.spaceMismatch = true;
            r.mismatch = true;
            r.fixed = false;
            r.error = "vectors.db contains foreign '" + *foreign +
                      "' vectors while embeddings.backend is 'simeon' (active space '" +
                      simeonTarget.spaceIdentity +
                      "') — recreate vectors with 'yams doctor --recreate-vectors --stop-daemon && "
                      "yams repair --embeddings --force' or update embeddings config to match";
            return r;
        }

        if (*r.modelDim == *dbDim) {
            r.mismatch = false;
            return r;
        }

        if (fixedDimProfile) {
            r.mismatch = true;
            r.fixed = false;
            r.error = "Simeon profile '" + simeonTarget.profileName + "' uses fixed dimension " +
                      std::to_string(*r.modelDim) + " while vectors.db has " +
                      std::to_string(*dbDim) +
                      "-dim vectors — recreate vectors or change "
                      "embeddings.simeon.encoder_profile";
            return r;
        }

        // Simeon vectors at a different dimension: align embeddings.simeon.output_dim + config dims
        r.mismatch = true;
        try {
            if (!ctx.writeConfigDims(*dbDim) ||
                !yams::config::write_config_value(configPath,
                                                  std::string("embeddings.simeon.output_dim"),
                                                  std::to_string(*dbDim))) {
                r.error = "Failed to update config: " + configPath.string();
                r.fixed = false;
                return r;
            }
            r.matchingModel = r.modelName;
            r.fixed = true;
        } catch (const std::exception& e) {
            r.error = std::string("Failed to update config: ") + e.what();
            r.fixed = false;
        }
        return r;
    }

    // Ambiguous auto/daemon backend with no preferred_model: NEVER scan models/*/model.onnx or
    // mutate config.toml (could overwrite preferred_model to a leftover ONNX model on a valid
    // Simeon DB).
    if ((r.backend.empty() || r.backend == "auto" || r.backend == "daemon") &&
        policy.preferredModel.empty()) {
        std::string dbSpaceDetail;
        if (auto storedSpace = vecutil::peekEmbeddingSpaceFromDb(vecDbPath)) {
            const char* kind = vecutil::isSimeonSpaceIdentity(*storedSpace) ? "Simeon" : "ONNX";
            dbSpaceDetail = " (vectors.db currently contains " + std::string(kind) + " space '" +
                            *storedSpace + "')";
        }
        r.mismatch = false;
        r.fixed = false;
        r.error = "Embedding backend is 'auto' with no preferred_model configured; set "
                  "embeddings.backend = \"simeon\" or \"onnxruntime\" explicitly before running "
                  "vector repair" +
                  dbSpaceDetail;
        return r;
    }

    // Non-Simeon (onnxruntime, or auto with explicit ONNX preferred_model): resolve active ONNX
    // model
    std::string modelName = policy.preferredModel;
    const fs::path modelsPath = dataPath / "models";
    if (r.backend == "onnxruntime" && modelName.empty()) {
        if (auto discovered = vecutil::discoverFirstOnnxModel(dataPath)) {
            modelName = *discovered;
        }
    }

    auto getModelDim = [&](const std::string& name) -> std::optional<size_t> {
        if (auto metaDim = vecutil::getModelDimensionFromMetadata(dataPath, name)) {
            return metaDim;
        }
        return vecutil::getModelDimensionHeuristic(name);
    };

    std::optional<size_t> modelDim;
    if (!modelName.empty()) {
        modelDim = getModelDim(modelName);
    }
    if (!modelDim && policy.dimension) {
        modelDim = policy.dimension;
    }
    r.modelName = modelName;
    r.modelDim = modelDim;

    // Inspect foreign embedding space before declaring alignment or mutating config
    const auto foreign = vecutil::detectForeignEmbeddingSpace(vecDbPath, r.backend, modelName);
    if (foreign && vecutil::isSimeonSpaceIdentity(*foreign)) {
        r.foreignEmbeddingSpace = *foreign;
        r.spaceMismatch = true;
        r.mismatch = true;
        r.fixed = false;
        r.error = "vectors.db contains Simeon vectors ('" + *foreign +
                  "') while embeddings.backend is '" + r.backend +
                  "' — recreate vectors with 'yams doctor --recreate-vectors --stop-daemon && "
                  "yams repair --embeddings --force' or switch embeddings.backend to 'simeon'";
        return r;
    }

    if (foreign) {
        r.foreignEmbeddingSpace = *foreign;
        r.spaceMismatch = true;
    }

    // Step 3: Check for mismatch (both dimension AND space must align)
    if (modelDim && *modelDim == *dbDim && !r.spaceMismatch) {
        r.mismatch = false;
        return r;
    }
    r.mismatch = true;

    // Step 4: Find an installed ONNX model that matches DB dimension (and foreign model space if
    // known), deterministically sorted by model directory name.
    std::vector<std::string> installedModels;
    std::error_code ec;
    if (fs::exists(modelsPath, ec) && fs::is_directory(modelsPath, ec)) {
        for (const auto& entry : fs::directory_iterator(modelsPath, ec)) {
            if (entry.is_directory(ec) && fs::exists(entry.path() / "model.onnx", ec)) {
                installedModels.push_back(entry.path().filename().string());
            }
        }
    }
    std::sort(installedModels.begin(), installedModels.end());

    std::string matchingModel;
    if (foreign) {
        for (const auto& name : installedModels) {
            auto dim = getModelDim(name);
            if (dim && *dim == *dbDim && vecutil::modelSpaceMatchesOnnxModel(*foreign, name)) {
                matchingModel = name;
                break;
            }
        }
    } else {
        for (const auto& name : installedModels) {
            auto dim = getModelDim(name);
            if (dim && *dim == *dbDim) {
                matchingModel = name;
                break;
            }
        }
    }

    if (matchingModel.empty()) {
        if (foreign) {
            r.error = "No installed ONNX model matches stored embedding space '" + *foreign +
                      "' (" + std::to_string(*dbDim) + "-dim)";
        } else {
            r.error = "No installed model matches " + std::to_string(*dbDim) + "-dim";
        }
        return r;
    }
    r.matchingModel = matchingModel;

    // Step 5: Fix config
    try {
        if (!ctx.writeConfigDims(*dbDim) ||
            !yams::config::write_config_value(configPath, std::string("embeddings.preferred_model"),
                                              matchingModel)) {
            r.error = "Failed to update config: " + configPath.string();
            r.fixed = false;
            return r;
        }
        r.fixed = true;
    } catch (const std::exception& e) {
        r.error = std::string("Failed to update config: ") + e.what();
        r.fixed = false;
    }

    return r;
}

void VectorFixRepair::render(std::ostream& os, const Result& r, bool jsonOutput) {
    using namespace yams::cli::ui;

    if (!r.dbDim) {
        const bool isNoVectors =
            r.error.empty() || r.error.find("No vectors.db") != std::string::npos;
        const std::string msg =
            r.error.empty() ? "No vectors.db found or no vectors stored yet" : r.error;
        if (jsonOutput) {
            os << nlohmann::json{{"status", isNoVectors ? "no_vectors" : "error"}, {"message", msg}}
                      .dump()
               << "\n";
        } else if (isNoVectors) {
            os << status_warning(msg) << "\n"
               << "Nothing to fix. Index some documents first with 'yams add'.\n";
        } else {
            os << status_error(msg) << "\n";
        }
        return;
    }

    if (jsonOutput) {
        if (r.fixed) {
            nlohmann::json j;
            j["status"] = "fixed";
            j["backend"] = r.backend;
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            j["db_dim"] = *r.dbDim;
            j["previous_model"] = r.modelName;
            if (r.modelDim)
                j["previous_model_dim"] = *r.modelDim;
            j["new_model"] = r.matchingModel;
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            j["new_model_dim"] = *r.dbDim;
            os << j.dump() << "\n";
        } else if (r.mismatch || !r.error.empty()) {
            nlohmann::json j;
            j["status"] = "error";
            j["backend"] = r.backend;
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            j["db_dim"] = *r.dbDim;
            j["model"] = r.modelName;
            if (r.modelDim)
                j["model_dim"] = *r.modelDim;
            j["mismatch"] = r.mismatch;
            j["space_mismatch"] = r.spaceMismatch;
            if (r.foreignEmbeddingSpace)
                j["foreign_embedding_space"] = *r.foreignEmbeddingSpace;
            j["fixed"] = false;
            j["error"] = r.error;
            os << j.dump() << "\n";
        } else {
            nlohmann::json j;
            j["status"] = "ok";
            j["backend"] = r.backend;
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            j["db_dim"] = *r.dbDim;
            j["model"] = r.modelName;
            if (r.modelDim)
                j["model_dim"] = *r.modelDim;
            j["mismatch"] = false;
            j["space_mismatch"] = false;
            os << j.dump() << "\n";
        }
        return;
    }

    if (!r.backend.empty())
        os << "Active backend: " << r.backend << "\n";
    if (r.dbDim)
        os << "DB stored dimension: " << *r.dbDim << "\n";
    if (r.modelDim)
        os << "Current model: " << r.modelName << " (" << *r.modelDim << "-dim)\n";

    if (!r.error.empty() && !r.fixed) {
        os << "\n" << status_error(r.error) << "\n";
        if (r.mismatch) {
            os << "\nOptions:\n";
            if (r.backend == "simeon" && r.spaceMismatch) {
                const size_t recreateDim = r.modelDim.value_or(1024U);
                os << "  1. Recreate vectors for Simeon: yams doctor --recreate-vectors --dim "
                   << recreateDim << " --stop-daemon && yams repair --embeddings --force\n";
                os << "  2. Switch to ONNX Runtime in config.toml: embeddings.backend = "
                      "\"onnxruntime\"\n";
            } else if (r.spaceMismatch && r.foreignEmbeddingSpace &&
                       vecutil::isSimeonSpaceIdentity(*r.foreignEmbeddingSpace)) {
                os << "  1. Recreate vectors for ONNX Runtime: yams doctor --recreate-vectors "
                      "--stop-daemon && yams repair --embeddings --force\n";
                os << "  2. Switch to Simeon in config.toml: embeddings.backend = \"simeon\"\n";
            } else {
                os << "  1. Download a model that matches " << *r.dbDim << "-dim\n";
                os << "  2. Recreate vectors with the default Simeon dimension (1024)\n";
            }
        }
        return;
    }

    if (!r.mismatch) {
        os << "\n" << status_ok("No dimension mismatch. DB and model are aligned.") << "\n";
        return;
    }

    if (r.fixed) {
        if (r.backend == "simeon") {
            os << "\n" << status_ok("Config updated for Simeon backend") << "\n";
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            os << "  embeddings.simeon.output_dim = " << *r.dbDim << "\n";
        } else {
            os << "\n" << status_ok("Found matching model: " + r.matchingModel) << "\n";
            os << "\n" << status_ok("Config updated") << "\n";
            os << "  embeddings.preferred_model = \"" << r.matchingModel << "\"\n";
        }
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        os << "  embeddings.embedding_dim = " << *r.dbDim << "\n";
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        os << "  vector_database.embedding_dim = " << *r.dbDim << "\n";
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
        os << "  vector_index.dimension = " << *r.dbDim << "\n\n";
        os << "Restart daemon to apply: yams daemon restart\n";
    }
}

namespace {

bool isExpectedShutdownDisconnect(std::string_view message) {
    return message.find("Broken pipe") != std::string_view::npos ||
           message.find("Connection reset") != std::string_view::npos ||
           message.find("Connection closed") != std::string_view::npos ||
           message.find("End of file") != std::string_view::npos ||
           message.find("EPIPE") != std::string_view::npos ||
           message.find("ECONNRESET") != std::string_view::npos;
}

} // namespace

yams::Result<void>
ensureDaemonStoppedForRecreate(bool stopDaemon, const std::function<bool()>& isRunning,
                               const std::function<yams::Result<void>()>& requestStop,
                               std::chrono::milliseconds timeout,
                               std::chrono::milliseconds pollInterval) {
    if (!isRunning || !isRunning()) {
        return yams::Result<void>{};
    }
    if (!stopDaemon) {
        return yams::Error{yams::ErrorCode::InvalidState,
                           "the daemon is running; stop it first (yams daemon stop) or pass "
                           "--stop-daemon and retry"};
    }
    if (!requestStop) {
        return yams::Error{yams::ErrorCode::InvalidState,
                           "unable to stop running daemon; stop it manually (yams daemon stop) and "
                           "retry"};
    }

    auto stopRes = requestStop();
    std::optional<yams::Error> deferredStopError;
    if (!stopRes) {
        // A fast shutdown may close the IPC socket before replying while the daemon process
        // finishes closing database handles; poll until deadline for expected disconnect errors.
        if (!isExpectedShutdownDisconnect(stopRes.error().message)) {
            if (!isRunning()) {
                return yams::Result<void>{};
            }
            return yams::Error{stopRes.error().code,
                               "failed to stop running daemon: " + stopRes.error().message};
        }
        deferredStopError = stopRes.error();
    }

    const auto deadline = std::chrono::steady_clock::now() + timeout;
    const auto step = std::max(pollInterval, std::chrono::milliseconds(1));
    while (isRunning()) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
            if (deferredStopError) {
                return yams::Error{deferredStopError->code,
                                   "failed to stop running daemon: " + deferredStopError->message};
            }
            return yams::Error{yams::ErrorCode::Timeout,
                               "timed out waiting for daemon to stop; stop it manually "
                               "(yams daemon stop) and retry"};
        }
        const auto remaining =
            std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now);
        std::this_thread::sleep_for(std::min(step, remaining));
    }
    return yams::Result<void>{};
}

} // namespace yams::cli::doctor
