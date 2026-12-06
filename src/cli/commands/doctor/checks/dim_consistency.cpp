#include <yams/cli/doctor/checks/dim_consistency.h>
#include <yams/cli/doctor/doctor_context.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/vector_db_util.h>
#include <yams/cli/yams_cli.h>
#include <yams/config/config_helpers.h>
#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/daemon.h>
#include <yams/daemon/ipc/ipc_protocol.h>

#include <filesystem>

namespace yams::cli::doctor {

DimConsistencyCheck::Result
DimConsistencyCheck::execute(const DoctorContext& ctx, const daemon::StatusResponse* daemonStatus) {
    Result r;

    const auto dataPath = ctx.dataDir();
    const auto vecDbPath = dataPath / "vectors.db";

    // Get DB dimension from daemon status, falling back to read-only local vectors.db inspection
    // so offline `yams doctor` still catches mismatches.
    if (daemonStatus) {
        r.dbDim = daemonStatus->vectorDbDim;
    }
    if (r.dbDim == 0) {
        if (auto localDim = vecutil::getDimensionFromDb(vecDbPath)) {
            r.dbDim = *localDim;
        }
    }

    // Resolve one command-local effective policy snapshot WITHOUT a data directory so an
    // existing vectors.db cannot become the target and self-mask a mismatch.
    const auto cfgPath = ctx.configPath();
    yams::daemon::DaemonConfig embeddingConfig;
    embeddingConfig.configFilePath = cfgPath;
    const auto policy = yams::daemon::ConfigResolver::resolveEmbeddingConfig(embeddingConfig, {});

    r.backend = policy.backend;
    if (r.backend == "auto" && daemonStatus && !daemonStatus->embeddingBackend.empty()) {
        r.backend = vecutil::normalizeEmbeddingBackend(daemonStatus->embeddingBackend);
    }
    const bool isSimeon = policy.isTrainingFree || r.backend == "simeon" ||
                          ((r.backend.empty() || r.backend == "auto" || r.backend == "daemon") &&
                           vecutil::isSimeonSpaceIdentity(policy.preferredModel));

    std::optional<vecutil::SimeonProfileTarget> simeonTarget;
    if (isSimeon) {
        std::optional<size_t> configuredDim = policy.dimension;
        if (daemonStatus && daemonStatus->embeddingAvailable && daemonStatus->embeddingDim > 0) {
            configuredDim = daemonStatus->embeddingDim;
        }
        simeonTarget = vecutil::resolveSimeonProfileTarget(cfgPath, configuredDim);
    }

    r.preferredModel = policy.preferredModel;
    if (isSimeon && simeonTarget &&
        (simeonTarget->profileName != "simeon-default" || r.preferredModel.empty())) {
        r.preferredModel = simeonTarget->profileName;
    } else if (r.backend == "onnxruntime" && r.preferredModel.empty()) {
        if (auto discovered = vecutil::discoverFirstOnnxModel(dataPath)) {
            r.preferredModel = *discovered;
        }
    }

    // Resolve target dimension from provider/config/backend/model (never from vectors.db)
    size_t targetDim = 0;
    std::string targetSrc;

    // Priority 1: Daemon model provider
    if (daemonStatus && daemonStatus->embeddingAvailable && daemonStatus->embeddingDim > 0) {
        targetDim = daemonStatus->embeddingDim;
        targetSrc = "daemon_provider";
    }

    // Fixed-dimension Simeon profiles (simeon-v1-384, static) take precedence over generic
    // embedding_dim keys, matching SimeonBackend::resolveEncoder().
    if (targetDim == 0 && isSimeon && simeonTarget &&
        (simeonTarget->profileName == "simeon-v1-384" || simeonTarget->profileName == "static")) {
        targetDim = simeonTarget->dimension;
        targetSrc = simeonTarget->dimSource;
    }

    // Priority 2: Explicit config or environment dimension
    if (targetDim == 0 && policy.dimension) {
        targetDim = *policy.dimension;
        const auto dimProvIt = policy.provenance.find("dimension");
        const std::string dimProv =
            (dimProvIt != policy.provenance.end()) ? dimProvIt->second : std::string{};
        switch (policy.dimensionSource) {
            case yams::daemon::EmbeddingDimensionSource::Config:
                targetSrc = dimProv.empty() ? "config" : "config(" + dimProv + ")";
                break;
            case yams::daemon::EmbeddingDimensionSource::Environment:
                targetSrc = "env(YAMS_EMBED_DIM)";
                break;
            default:
                targetSrc = dimProv;
                break;
        }
    }

    // Priority 3: Backend profile/default (Simeon) or ONNX model metadata/heuristic
    if (targetDim == 0) {
        if (isSimeon && simeonTarget) {
            targetDim = simeonTarget->dimension;
            targetSrc = simeonTarget->dimSource;
        } else if (!r.preferredModel.empty()) {
            if (auto cfgDim = vecutil::getModelDimensionFromMetadata(dataPath, r.preferredModel)) {
                targetDim = *cfgDim;
                targetSrc = "model_metadata(" + r.preferredModel + ")";
            } else if (auto heurDim = vecutil::getModelDimensionHeuristic(r.preferredModel)) {
                targetDim = *heurDim;
                targetSrc = "model_heuristic(" + r.preferredModel + ")";
            }
        }
    }

    r.targetDim = targetDim;
    r.targetSource = targetSrc;
    r.mismatch = (targetDim != 0 && r.dbDim != 0 && r.dbDim != targetDim);

    // Foreign embedding-space check: catches same-dimension different-space mismatches
    // (e.g. 1024-d Simeon DB vs 1024-d ONNX bge-large, or 384-d simeon-v1-384 vs configurable 384).
    const std::string expectedSimeonSpace =
        (isSimeon && simeonTarget) ? simeonTarget->spaceIdentity : std::string{};
    if (auto foreign = vecutil::detectForeignEmbeddingSpace(vecDbPath, r.backend, r.preferredModel,
                                                            expectedSimeonSpace)) {
        r.foreignEmbeddingSpace = std::move(*foreign);
        r.spaceMismatch = true;
    }

    // Config consistency check
    std::error_code cfgEc;
    if (!cfgPath.empty() && std::filesystem::exists(cfgPath, cfgEc) && !cfgEc) {
        auto dimConfig = ctx.readConfigDims();
        if ((dimConfig.embeddings && dimConfig.vectorDb &&
             *dimConfig.embeddings != *dimConfig.vectorDb) ||
            (dimConfig.embeddings && dimConfig.index &&
             *dimConfig.embeddings != *dimConfig.index) ||
            (dimConfig.vectorDb && dimConfig.index && *dimConfig.vectorDb != *dimConfig.index)) {
            r.configInconsistent = true;
        }
    }

    return r;
}

void DimConsistencyCheck::render(std::ostream& os, const Result& r) {
    using namespace yams::cli::ui;

    if (r.dbDim == 0) {
        os << "Vector database is not ready according to the daemon.\n";
        return;
    }

    if (r.targetDim == 0) {
        os << "DB dimension: " << r.dbDim
           << ". Unable to resolve target embedding dimension from config or models."
           << "\n";
        if (r.spaceMismatch && r.foreignEmbeddingSpace) {
            os << "\n⚠ Embedding space mismatch detected.\n";
            os << "- Stored vectors belong to '" << *r.foreignEmbeddingSpace
               << "' which does not match active backend '" << r.backend << "'.\n";
        }
        return;
    }

    os << "DB dimension: " << r.dbDim << ", Target ('" << r.targetSource
       << "') dimension: " << r.targetDim;
    if (!r.backend.empty()) {
        os << " [backend=" << r.backend << "]";
    }
    os << "\n";

    if (r.mismatch) {
        os << "\n⚠ Embedding dimension mismatch detected.\n";
        os << "- Stored vectors are " << r.dbDim << "-d but target requires " << r.targetDim
           << "-d.\n";
        os << "- This will cause vector search to fail or return incorrect results.\n";
        if (r.spaceMismatch && r.foreignEmbeddingSpace) {
            os << "- Stored vectors belong to foreign embedding space '" << *r.foreignEmbeddingSpace
               << "' (active backend: " << r.backend << ").\n";
        }
        os << "\nTo fix this, you can either:\n";
        os << "  1. Change your model/config to match the database (" << r.dbDim << "-d).\n";
        os << "  2. Recreate the vector database with the new dimension (" << r.targetDim
           << "-d).\n";
        os << "     (yams doctor --recreate-vectors --dim " << r.targetDim
           << " --stop-daemon && yams repair --embeddings --force)\n";
    } else if (r.spaceMismatch && r.foreignEmbeddingSpace) {
        os << "\n⚠ Embedding space mismatch detected (dimensions match at " << r.dbDim
           << "-d, but vector spaces differ).\n";
        os << "- Stored vectors belong to '" << *r.foreignEmbeddingSpace
           << "', while active backend is '" << r.backend << "'";
        if (!r.preferredModel.empty()) {
            os << " (model '" << r.preferredModel << "')";
        }
        os << ".\n";
        os << "- Querying vectors from a different embedding space yields invalid similarity "
              "scores.\n";
        os << "\nTo fix this, you can either:\n";
        os << "  1. Recreate vectors for the active backend:\n";
        os << "     yams doctor --recreate-vectors --dim " << r.targetDim
           << " --stop-daemon && yams repair --embeddings --force\n";
        os << "  2. Switch embeddings.backend / preferred_model in config.toml to match '"
           << *r.foreignEmbeddingSpace << "'.\n";
    } else {
        os << ui::status_ok("Embedding dimension matches model.") << "\n";
    }
}

} // namespace yams::cli::doctor
