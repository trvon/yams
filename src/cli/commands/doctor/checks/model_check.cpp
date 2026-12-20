#include <yams/cli/doctor/checks/model_check.h>
#include <yams/cli/doctor/doctor_context.h>
#include <yams/cli/doctor/plugin_trust.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/vector_db_util.h>
#include <yams/cli/yams_cli.h>
#include <yams/config/config_helpers.h>
#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/daemon.h>
#include <yams/daemon/ipc/ipc_protocol.h>

#include <algorithm>
#include <cstdlib>
#include <filesystem>

namespace yams::cli::doctor {

ModelCheck::Result ModelCheck::execute(const DoctorContext& ctx,
                                       const daemon::StatusResponse* daemonStatus) {
    namespace fs = std::filesystem;
    Result r;

    const fs::path dataPath = ctx.dataDir();
    const fs::path newBase = dataPath / "models";
    r.newLocationPath = newBase.string();

    // Resolve active embedding policy from config (without dataDir so vectors.db doesn't mask dim)
    yams::daemon::DaemonConfig embeddingConfig;
    embeddingConfig.configFilePath = ctx.configPath();
    const auto policy = yams::daemon::ConfigResolver::resolveEmbeddingConfig(embeddingConfig, {});

    r.backend = policy.backend;
    if (r.backend == "auto" && daemonStatus && !daemonStatus->embeddingBackend.empty()) {
        r.backend = vecutil::normalizeEmbeddingBackend(daemonStatus->embeddingBackend);
    }
    r.isTrainingFree = policy.isTrainingFree || r.backend == "simeon" ||
                       ((r.backend.empty() || r.backend == "auto" || r.backend == "daemon") &&
                        vecutil::isSimeonSpaceIdentity(policy.preferredModel));
    r.activeModel = policy.preferredModel;
    if (r.backend == "onnxruntime" && r.activeModel.empty()) {
        if (auto discovered = vecutil::discoverFirstOnnxModel(dataPath)) {
            r.activeModel = *discovered;
        }
    }

    if (r.isTrainingFree) {
        const auto simeonTarget =
            vecutil::resolveSimeonProfileTarget(ctx.configPath(), policy.dimension);
        if (simeonTarget.profileName != "simeon-default" || r.activeModel.empty()) {
            r.activeModel = simeonTarget.profileName;
        }
        if (daemonStatus && daemonStatus->embeddingAvailable && daemonStatus->embeddingDim > 0) {
            r.activeDim = daemonStatus->embeddingDim;
        } else if (simeonTarget.profileName == "simeon-v1-384" ||
                   simeonTarget.profileName == "static") {
            r.activeDim = simeonTarget.dimension;
        } else if (policy.dimension) {
            r.activeDim = *policy.dimension;
        } else {
            r.activeDim = simeonTarget.dimension;
        }
    } else if (daemonStatus && daemonStatus->embeddingAvailable && daemonStatus->embeddingDim > 0) {
        r.activeDim = daemonStatus->embeddingDim;
    } else if (policy.dimension) {
        r.activeDim = *policy.dimension;
    } else if (!r.activeModel.empty()) {
        if (auto cfgDim = vecutil::getModelDimensionFromMetadata(dataPath, r.activeModel)) {
            r.activeDim = *cfgDim;
        } else if (auto heurDim = vecutil::getModelDimensionHeuristic(r.activeModel)) {
            r.activeDim = *heurDim;
        }
    }

    std::error_code ec;

    // Check old location (~/.yams/models) if HOME (or USERPROFILE on Windows) is set
    auto home = yams::config::getenv_optional("HOME");
    if (!home) {
        home = yams::config::getenv_optional("USERPROFILE");
    }
    if (home) {
        fs::path oldBase = fs::path(*home) / ".yams" / "models";
        size_t oldCount = 0;
        if (fs::exists(oldBase, ec) && fs::is_directory(oldBase, ec)) {
            for (const auto& entry : fs::directory_iterator(oldBase, ec)) {
                if (entry.is_directory(ec) && fs::exists(entry.path() / "model.onnx", ec)) {
                    oldCount++;
                }
            }
        }
        r.oldLocationCount = oldCount;
        if (oldCount > 0) {
            r.oldLocationPath = oldBase.string();
        }
    }

    // Backend-specific checks for onnxruntime
    if (r.backend == "onnxruntime") {
        if (auto pluginLoc = PluginTrust::findOnnxPlugin(daemonStatus)) {
            r.onnxPluginFound = true;
            r.onnxPluginPath = *pluginLoc;
        }
        if (r.activeModel.empty() || vecutil::isSimeonSpaceIdentity(r.activeModel)) {
            r.activeModelMissing = true;
        } else {
            const fs::path activeDir = newBase / r.activeModel;
            if (!fs::exists(activeDir / "model.onnx", ec)) {
                r.activeModelMissing = true;
            } else {
                const bool hasConfig = fs::exists(activeDir / "config.json", ec) ||
                                       fs::exists(activeDir / "sentence_bert_config.json", ec);
                const bool hasTokenizer = fs::exists(activeDir / "tokenizer.json", ec);
                r.activeModelMissingConfig = !hasConfig;
                r.activeModelMissingTokenizer = !hasTokenizer;
            }
        }
    }

    if (!fs::exists(newBase, ec) || !fs::is_directory(newBase, ec)) {
        return r;
    }

    for (const auto& entry : fs::directory_iterator(newBase, ec)) {
        if (!entry.is_directory(ec))
            continue;
        const auto& dir = entry.path();
        auto name = dir.filename().string();

        const bool hasOnnx = fs::exists(dir / "model.onnx", ec);
        if (!hasOnnx)
            continue;

        ModelInfo info;
        info.name = name;

        if (auto cfgDim = vecutil::getModelDimensionFromMetadata(dataPath, name)) {
            info.dim = static_cast<int>(*cfgDim);
            info.dimSource = "metadata";
        } else if (auto heurDim = vecutil::getModelDimensionHeuristic(name)) {
            info.dim = static_cast<int>(*heurDim);
            info.dimSource = "heuristic";
        }

        const bool hasConfig = fs::exists(dir / "config.json", ec) ||
                               fs::exists(dir / "sentence_bert_config.json", ec);
        const bool hasTokenizer = fs::exists(dir / "tokenizer.json", ec);

        info.missingConfig = !hasConfig;
        info.missingTokenizer = !hasTokenizer;

        r.models.push_back(std::move(info));
    }

    std::sort(r.models.begin(), r.models.end(),
              [](const ModelInfo& a, const ModelInfo& b) { return a.name < b.name; });

    return r;
}

void ModelCheck::render(std::ostream& os, const Result& r) {
    using namespace yams::cli::ui;

    if (r.isTrainingFree) {
        const size_t dim = r.activeDim > 0 ? r.activeDim : 1024U;
        os << "\nBackend: simeon (training-free, in-process, dim=" << dim << ")\n";
    } else if (r.backend == "onnxruntime") {
        os << "\nBackend: onnxruntime";
        if (!r.activeModel.empty()) {
            os << " (model=" << r.activeModel;
            if (r.activeDim > 0) {
                os << ", dim=" << r.activeDim;
            }
            os << ")";
        }
        os << "\n";
        if (!r.onnxPluginFound) {
            os << "  "
               << status_warning("yams_onnx_plugin not found in plugin search/trusted paths — "
                                 "ONNX embeddings require the ONNX Runtime plugin")
               << "\n";
        }
        if (r.activeModelMissing) {
            if (r.activeModel.empty()) {
                os << "  "
                   << status_warning("No ONNX model installed under " + r.newLocationPath +
                                     " — download one with 'yams model --download "
                                     "all-MiniLM-L6-v2'")
                   << "\n";
            } else {
                os << "  "
                   << status_warning("Active ONNX model '" + r.activeModel +
                                     "' is missing model.onnx — run 'yams model --download " +
                                     r.activeModel + "'")
                   << "\n";
            }
        } else {
            if (r.activeModelMissingConfig) {
                os << "  "
                   << status_warning("Active model '" + r.activeModel +
                                     "' is missing config.json — run 'yams model download "
                                     "--apply-config " +
                                     r.activeModel + " --force'")
                   << "\n";
            }
            if (r.activeModelMissingTokenizer) {
                os << "  "
                   << status_warning("Active model '" + r.activeModel +
                                     "' is missing tokenizer.json — run 'yams model download "
                                     "--apply-config " +
                                     r.activeModel + " --force'")
                   << "\n";
            }
        }
    } else if (!r.backend.empty()) {
        os << "\nBackend: " << r.backend << "\n";
    }

    if (r.oldLocationCount > 0) {
        os << "\n";
        os << "  "
           << status_warning("Found " + std::to_string(r.oldLocationCount) +
                             " model(s) in OLD location: " + r.oldLocationPath)
           << "\n";
        os << "  " << status_warning("Models should be in unified storage: " + r.newLocationPath)
           << "\n";
        os << "\nMigration command:\n";
        os << "  mkdir -p " << r.newLocationPath << "\n";
        os << "  mv " << r.oldLocationPath << "/* " << r.newLocationPath << "/\n";
        os << "  yams daemon restart\n\n";
    }

    if (!r.models.empty()) {
        if (r.isTrainingFree) {
            os << "\nModels (installed ONNX, inactive under simeon)\n"
                  "----------------------------------------------\n";
        } else {
            os << "\nModels (installed)\n-------------------\n";
        }
        std::vector<std::string> warnings;
        for (const auto& m : r.models) {
            if (m.dim > 0) {
                const std::string& src =
                    m.dimSource.empty() ? std::string("heuristic") : m.dimSource;
                os << "- " << m.name << ": dim=" << m.dim << " (" << src << ")\n";
            } else {
                os << "- " << m.name << ": dim=unknown\n";
            }

            if (!r.isTrainingFree) {
                if (m.missingConfig)
                    warnings.push_back(
                        "  - " + m.name +
                        ": missing config.json — run 'yams model download --apply-config " +
                        m.name + " --force'");
                if (m.name.find("nomic") != std::string::npos && m.missingTokenizer)
                    warnings.push_back(
                        "  - " + m.name +
                        ": missing tokenizer.json — run 'yams model download --apply-config " +
                        m.name + " --force'");
            }
        }

        if (!warnings.empty()) {
            os << "\nSome models are missing companion files required for robust inference.\n";
            for (const auto& w : warnings)
                os << w << "\n";
            os << "\nTip: You can also supply --hf <org/name> when downloading if the name "
                  "isn't recognized.\n";
        }
    }
}

} // namespace yams::cli::doctor
