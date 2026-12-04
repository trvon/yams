#include <yams/cli/doctor/doctor_context.h>
#include <yams/cli/doctor/repairs/vector_fix.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/vector_db_util.h>
#include <yams/cli/yams_cli.h>
#include <yams/config/config_helpers.h>
#include <yams/daemon/components/ConfigResolver.h>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <sqlite3.h>
#include <algorithm>
#include <filesystem>
#include <thread>

namespace yams::cli::doctor {

VectorFixRepair::VectorFixRepair(YamsCLI* cli) : cli_(cli) {}

VectorFixRepair::Result VectorFixRepair::execute(const DoctorContext& ctx) {
    namespace fs = std::filesystem;
    Result r;

    if (!cli_) {
        r.error = "CLI context unavailable";
        return r;
    }

    auto vecDbPath = cli_->getDataPath() / "vectors.db";
    auto configPath = ctx.configPath();

    // Step 1: Read DB dimension
    std::optional<size_t> dbDim;
    if (fs::exists(vecDbPath)) {
        sqlite3* db = nullptr;
        if (sqlite3_open(vecDbPath.string().c_str(), &db) == SQLITE_OK && db) {
            const char* sql1 = "SELECT DISTINCT embedding_dim FROM vectors LIMIT 1";
            sqlite3_stmt* stmt = nullptr;
            if (sqlite3_prepare_v2(db, sql1, -1, &stmt, nullptr) == SQLITE_OK) {
                if (sqlite3_step(stmt) == SQLITE_ROW) {
                    dbDim = static_cast<size_t>(sqlite3_column_int(stmt, 0));
                }
                sqlite3_finalize(stmt);
            }
            if (!dbDim) {
                const char* sql2 =
                    "SELECT sql FROM sqlite_master WHERE name='doc_embeddings' LIMIT 1";
                if (sqlite3_prepare_v2(db, sql2, -1, &stmt, nullptr) == SQLITE_OK) {
                    if (sqlite3_step(stmt) == SQLITE_ROW) {
                        const unsigned char* txt = sqlite3_column_text(stmt, 0);
                        if (txt) {
                            std::string ddl(reinterpret_cast<const char*>(txt));
                            auto pos = ddl.find("float[");
                            if (pos != std::string::npos) {
                                auto end = ddl.find(']', pos);
                                if (end != std::string::npos && end > pos + 6) {
                                    std::string num = ddl.substr(pos + 6, end - (pos + 6));
                                    try {
                                        dbDim = static_cast<size_t>(std::stoul(num));
                                    } catch (const std::exception& error) {
                                        spdlog::debug("Unable to parse legacy vector dimension: {}",
                                                      error.what());
                                    }
                                }
                            }
                        }
                    }
                    sqlite3_finalize(stmt);
                }
            }
            sqlite3_close(db);
        }
    }

    if (!dbDim) {
        r.error = "No vectors.db found or no vectors stored yet";
        return r;
    }
    r.dbDim = dbDim;

    // Step 2: Find current model dimension
    std::optional<size_t> modelDim;
    std::string modelName = cli_->getResolvedEmbeddingConfig().preferredModel;
    fs::path modelsPath = cli_->getDataPath() / "models";

    if (modelName.empty()) {
        std::error_code ec;
        if (fs::exists(modelsPath, ec) && fs::is_directory(modelsPath, ec)) {
            for (const auto& entry : fs::directory_iterator(modelsPath, ec)) {
                if (!entry.is_directory())
                    continue;
                if (fs::exists(entry.path() / "model.onnx", ec)) {
                    modelName = entry.path().filename().string();
                    break;
                }
            }
        }
    }

    auto getModelDim = [&](const std::string& name) -> std::optional<size_t> {
        auto dataPath = cli_ ? cli_->getDataPath() : yams::config::get_data_dir();
        if (auto metaDim = vecutil::getModelDimensionFromMetadata(dataPath, name))
            return metaDim;
        return vecutil::getModelDimensionHeuristic(name);
    };

    if (!modelName.empty()) {
        modelDim = getModelDim(modelName);
        r.modelName = modelName;
        r.modelDim = modelDim;
    }

    // Step 3: Check for mismatch
    if (modelDim && *modelDim == *dbDim) {
        r.mismatch = false;
        return r;
    }
    r.mismatch = true;

    // Step 4: Find a model that matches DB dimension
    std::string matchingModel;
    std::error_code ec;
    if (fs::exists(modelsPath, ec) && fs::is_directory(modelsPath, ec)) {
        for (const auto& entry : fs::directory_iterator(modelsPath, ec)) {
            if (!entry.is_directory())
                continue;
            if (!fs::exists(entry.path() / "model.onnx", ec))
                continue;
            std::string name = entry.path().filename().string();
            auto dim = getModelDim(name);
            if (dim && *dim == *dbDim) {
                matchingModel = name;
                break;
            }
        }
    }

    if (matchingModel.empty()) {
        r.error = "No installed model matches " + std::to_string(*dbDim) + "-dim";
        return r;
    }
    r.matchingModel = matchingModel;

    // Step 5: Fix config
    try {
        ctx.writeConfigDims(*dbDim);
        if (!matchingModel.empty()) {
            yams::config::write_config_value(configPath, std::string("embeddings.preferred_model"),
                                             matchingModel);
        }
        r.fixed = true;
    } catch (const std::exception& e) {
        r.error = std::string("Failed to update config: ") + e.what();
    }

    return r;
}

void VectorFixRepair::render(std::ostream& os, const Result& r, bool jsonOutput) {
    using namespace yams::cli::ui;

    if (!r.error.empty() && !r.dbDim) {
        if (jsonOutput)
            os << nlohmann::json{{"status", "no_vectors"}, {"message", r.error}}.dump() << "\n";
        else
            os << status_warning(r.error) << "\n"
               << "Nothing to fix. Index some documents first with 'yams add'.\n";
        return;
    }

    if (jsonOutput) {
        if (r.fixed) {
            nlohmann::json j;
            j["status"] = "fixed";
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            j["db_dim"] = *r.dbDim;
            j["previous_model"] = r.modelName;
            if (r.modelDim)
                j["previous_model_dim"] = *r.modelDim;
            j["new_model"] = r.matchingModel;
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            j["new_model_dim"] = *r.dbDim;
            os << j.dump() << "\n";
        } else if (r.mismatch) {
            nlohmann::json j;
            j["status"] = "error";
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            j["db_dim"] = *r.dbDim;
            j["model"] = r.modelName;
            if (r.modelDim)
                j["model_dim"] = *r.modelDim;
            j["mismatch"] = true;
            j["fixed"] = false;
            j["error"] = r.error;
            os << j.dump() << "\n";
        } else {
            nlohmann::json j;
            j["status"] = "ok";
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            j["db_dim"] = *r.dbDim;
            j["model"] = r.modelName;
            // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
            j["model_dim"] = *r.modelDim;
            j["mismatch"] = false;
            os << j.dump() << "\n";
        }
        return;
    }

    if (r.dbDim)
        os << "DB stored dimension: " << *r.dbDim << "\n";
    if (r.modelDim)
        os << "Current model: " << r.modelName << " (" << *r.modelDim << "-dim)\n";

    if (!r.mismatch) {
        os << "\n" << status_ok("No dimension mismatch. DB and model are aligned.") << "\n";
        return;
    }

    if (!r.error.empty() && !r.fixed) {
        os << "\n" << status_error(r.error) << "\n\n";
        os << "Options:\n";
        os << "  1. Download a model that matches " << *r.dbDim << "-dim\n";
        os << "  2. Recreate vectors with the default Simeon dimension (1024)\n";
        return;
    }

    if (r.fixed) {
        os << "\n" << status_ok("Found matching model: " + r.matchingModel) << "\n";
        os << "\n" << status_ok("Config updated") << "\n";
        os << "  embeddings.preferred_model = \"" << r.matchingModel << "\"\n";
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
