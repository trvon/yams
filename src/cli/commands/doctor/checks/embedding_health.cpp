#include <yams/cli/doctor/checks/embedding_health.h>
#include <yams/cli/doctor/doctor_context.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/vector_db_util.h>
#include <yams/cli/yams_cli.h>
#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/daemon.h>
#include <yams/daemon/ipc/ipc_protocol.h>

#include <string_view>

namespace yams::cli::doctor {

EmbeddingHealthCheck::Result EmbeddingHealthCheck::execute(const DoctorContext& ctx,
                                                           const daemon::StatusResponse* status) {
    Result r;

    yams::daemon::DaemonConfig embeddingConfig;
    embeddingConfig.configFilePath = ctx.configPath();
    const auto policy = yams::daemon::ConfigResolver::resolveEmbeddingConfig(embeddingConfig, {});

    r.backend = policy.backend;
    if (status && !status->embeddingBackend.empty()) {
        const auto daemonBackend = vecutil::normalizeEmbeddingBackend(status->embeddingBackend);
        if (r.backend == "auto" || r.backend.empty()) {
            r.backend = daemonBackend;
        }
    }

    if (status) {
        r.embeddingAvailable = status->embeddingAvailable;
        r.modelId = status->embeddingModel;
        if (status->embeddingDim > 0 && status->vectorDbDim > 0 &&
            status->embeddingDim != status->vectorDbDim) {
            r.dimMismatch = 1;
        }

        // Check embedding_degraded readiness state and reason
        if (auto it = status->readinessStates.find("embedding_degraded");
            it != status->readinessStates.end() && it->second) {
            r.degraded = true;
            constexpr std::string_view kReasonPrefix = "embedding_degraded_reason_";
            for (const auto& kv : status->readinessStates) {
                if (kv.second && kv.first.rfind(kReasonPrefix, 0) == 0) {
                    r.degradedReason = kv.first.substr(kReasonPrefix.size());
                    break;
                }
            }
        }

        // Stale count: check repair metrics from cached state
        const auto& state = ctx.cachedState();
        if (state.stats) {
            auto getU64 = [&](const char* k) -> uint64_t {
                auto it = state.stats->additionalStats.find(k);
                if (it == state.stats->additionalStats.end())
                    return 0;
                try {
                    return static_cast<uint64_t>(std::stoull(it->second));
                } catch (...) {
                    return 0;
                }
            };
            r.staleCount = getU64("repair_stale_embeddings");
        }
    }

    const bool isSimeon = policy.isTrainingFree || r.backend == "simeon" ||
                          ((r.backend.empty() || r.backend == "auto" || r.backend == "daemon") &&
                           vecutil::isSimeonSpaceIdentity(policy.preferredModel));
    std::string expectedSimeonSpace;
    if (isSimeon) {
        std::optional<size_t> configuredDim = policy.dimension;
        if (status && status->embeddingAvailable && status->embeddingDim > 0) {
            configuredDim = status->embeddingDim;
        }
        const auto simeonTarget =
            vecutil::resolveSimeonProfileTarget(ctx.configPath(), configuredDim);
        expectedSimeonSpace = simeonTarget.spaceIdentity;
        if (r.modelId.empty() ||
            (r.modelId == "simeon-default" && simeonTarget.profileName != "simeon-default")) {
            r.modelId = simeonTarget.profileName;
        }
    }

    if (r.modelId.empty()) {
        r.modelId = policy.preferredModel;
        if (r.backend == "onnxruntime" && r.modelId.empty()) {
            if (auto discovered = vecutil::discoverFirstOnnxModel(ctx.dataDir())) {
                r.modelId = *discovered;
            }
        }
    }

    // Check vectors.db for rows from a foreign embedding space
    const auto vecDbPath = ctx.dataDir() / "vectors.db";
    if (auto foreign = vecutil::detectForeignEmbeddingSpace(vecDbPath, r.backend, r.modelId,
                                                            expectedSimeonSpace)) {
        r.foreignEmbeddingSpace = std::move(*foreign);
        r.spaceMismatch = true;
    }

    if (r.dimMismatch > 0 || r.staleCount > 0 || r.degraded || r.spaceMismatch) {
        r.ok = false;
    }
    return r;
}

void EmbeddingHealthCheck::render(std::ostream& os, const Result& r) {
    using namespace yams::cli::ui;

    if (!r.embeddingAvailable) {
        std::string msg = "Embedding subsystem not available";
        if (!r.backend.empty()) {
            msg += " (backend=" + r.backend + ")";
        }
        os << "  " << status_warning(msg) << "\n";
    } else {
        os << "  " << status_ok("Embedding: available");
        if (!r.backend.empty() || !r.modelId.empty()) {
            os << " (";
            if (!r.backend.empty()) {
                os << "backend=" << r.backend;
                if (!r.modelId.empty()) {
                    os << ", ";
                }
            }
            if (!r.modelId.empty()) {
                os << "model=" << r.modelId;
            }
            os << ")";
        }
        os << "\n";
    }

    if (r.degraded) {
        std::string msg = "Embedding subsystem is degraded";
        if (!r.degradedReason.empty()) {
            msg += " (reason: " + r.degradedReason + ")";
        }
        os << "  " << status_error(msg) << "\n";
        os << "  → Run 'yams doctor embeddings clear-degraded' or inspect daemon logs.\n";
    }

    if (r.dimMismatch > 0) {
        os << "  " << status_error("Embedding dimension mismatch — DB and model dims differ")
           << "\n";
    }

    if (r.spaceMismatch && r.foreignEmbeddingSpace) {
        os << "  "
           << status_error("Foreign embedding space in vectors.db: '" + *r.foreignEmbeddingSpace +
                           "' does not match active backend '" + r.backend + "'")
           << "\n";
        os << "  → Recreate vectors ('yams doctor --recreate-vectors --stop-daemon && yams repair "
              "--embeddings --force') or switch embeddings.backend.\n";
    }

    if (r.staleCount > 0) {
        os << "  "
           << status_warning(std::to_string(r.staleCount) + " stale embedding(s) need regeneration")
           << "\n";
    }

    if (r.embeddingAvailable && r.ok) {
        os << "  " << status_ok("Embedding health: OK") << "\n";
    }
}

} // namespace yams::cli::doctor
