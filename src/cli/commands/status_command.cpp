// pi-lens-ignore: fatal error
#include <nlohmann/json.hpp>
#include <algorithm>
#include <cstdlib>
#include <future>
#include <iomanip>
#include <iostream>
#include <vector>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>

#ifdef __unix__
#include <sys/stat.h>
#endif
#include <chrono>

#include "status_command_render.h"
#include <yams/cli/command.h>
#include <yams/cli/daemon_helpers.h>
#include <yams/cli/daemon_status_render.h>
#include <yams/cli/p2p_pair_ux.h>
#include <yams/cli/recommendation_util.h>
#include <yams/cli/result_helpers.h>
#include <yams/cli/status_metrics.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/vector_db_util.h>
#include <yams/cli/yams_cli.h>
#include <yams/config/config_helpers.h>
#include <yams/config/config_migration.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/storage/corpus_stats.h>
#include <yams/vector/embedding_service.h>
#include <yams/vector/vector_database.h>

namespace yams::cli {

namespace fs = std::filesystem;

class StatusCommand : public ICommand {
    std::string repoPath_;

public:
    std::string getName() const override { return "status"; }

    std::string getDescription() const override {
        return "Show quick system status and health overview";
    }

    void registerCommand(CLI::App& app, YamsCLI* cli) override {
        cli_ = cli;

        auto* cmd = app.add_subcommand("status", getDescription());
        cmd->alias("stats");

        cmd->add_flag("--json", jsonOutput_, "Output in JSON format");
        cmd->add_option("--format", format_, "Output format: text, json")
            ->default_val("text")
            ->check(CLI::IsMember({"text", "json"}));
        cmd->add_flag("-v,--verbose", verbose_, "Show detailed information");
        cmd->add_flag("--no-physical", noPhysical_,
                      "Skip physical size fallback scan; use daemon stats only");
        cmd->add_flag("--probe", probeOnly_,
                      "Fast non-blocking daemon readiness probe (skips local storage fallback)");
        cmd->add_flag(
            "--corpus", corpusStats_,
            "Show corpus statistics for search tuning (doc counts, content type ratios, coverage)");

        cmd->add_option("--repo", repoPath_,
                        "Check tracked repo files against the index (exit 0: fresh, 3: stale)");
        cmd->callback([this]() {
            if (format_ == "json" || (cli_ && cli_->getJsonOutput())) {
                jsonOutput_ = true;
            }
            if (!repoPath_.empty()) {
                const auto files = readRepoFiles(repoPath_);
                auto result = cli_->repoFreshness(files);
                if (!result) {
                    exitOnError(Result<void>{result.error()}, "Repo status");
                    return;
                }
                const auto& diff = result.value();
                if (jsonOutput_ || cli_->getJsonOutput()) {
                    std::cout << nlohmann::json{{"repo", files.root.string()},
                                                {"tracked", diff.tracked},
                                                {"stale", diff.changed.size()},
                                                {"missing", diff.missing.size()},
                                                {"fresh", !diff.stale()}}
                                     .dump()
                              << '\n';
                } else {
                    std::cout << "Repo: " << files.root.string() << "\nTracked: " << diff.tracked
                              << "\nStale: " << diff.changed.size()
                              << "\nMissing: " << diff.missing.size() << '\n';
                }
                if (diff.stale())
                    throw CLI::RuntimeError(3);
                return;
            }
            exitOnError(execute(), "Status command");
        });
    }

    Result<void> execute() override {
        probeJsonEmitted_ = false;
        const auto timeout =
            probeOnly_ ? std::chrono::milliseconds{3000} : std::chrono::milliseconds{10000};
        auto res = yams::cli::run_result<void>(this->executeAsync(), timeout, getExecutor());
        if (!res && probeOnly_ && jsonOutput_ && !probeJsonEmitted_) {
            emitProbeErrorJson(res.error().message);
        }
        return res;
    }

    boost::asio::awaitable<Result<void>> executeAsync() override {
        try {
            const bool cliOneShot = yams::cli::cli_one_shot_enabled();

            if (cli_ && cli_->hasExplicitDataDir()) {
                std::error_code storeEc;
                const auto dataDir = cli_->getDataPath();
                if (!std::filesystem::exists(dataDir / "yams.db", storeEc)) {
                    const std::string errMsg = "no YAMS store at " + dataDir.string() +
                                               "; run `yams --data-dir " + dataDir.string() +
                                               " init`";
                    if (jsonOutput_) {
                        if (probeOnly_) {
                            emitProbeErrorJson(errMsg, dataDir.string());
                        } else {
                            std::cout << nlohmann::json{{"status", "not_initialized"},
                                                        {"dataDir", dataDir.string()}}
                                             .dump()
                                      << std::endl;
                        }
                    }
                    co_return Error{ErrorCode::NotInitialized, errMsg};
                }
            }

            // Try daemon-first for quick status snapshot
            {
                const auto explicitDataDir = (cli_ && cli_->hasExplicitDataDir())
                                                 ? cli_->getDataPath()
                                                 : std::filesystem::path{};
                yams::cli::CliDaemonRequestOptions daemonOpts;
                daemonOpts.accessPolicy =
                    probeOnly_ ? yams::cli::CliDaemonAccessPolicy::RequireSocket
                               : yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback;
                daemonOpts.requestTimeout =
                    probeOnly_ ? std::chrono::seconds(2) : std::chrono::seconds(10);
                daemonOpts.readyTimeout =
                    probeOnly_ ? std::chrono::seconds(1) : daemonOpts.readyTimeout;
                daemonOpts.singleUseConnections = cliOneShot;
                auto cfg = yams::cli::build_cli_daemon_client_config(getExecutor(), explicitDataDir,
                                                                     daemonOpts);
                if (probeOnly_) {
                    cfg.autoStart = false;
                    cfg.connectTimeout = std::chrono::seconds(1);
                    cfg.headerTimeout = std::chrono::seconds(2);
                    cfg.bodyTimeout = std::chrono::seconds(2);
                    cfg.maxRetries = 1;
                    cfg.initializingRetryBudgetMs = std::chrono::milliseconds(0);
                }
                auto planRes = yams::cli::prepare_cli_daemon_client_plan(
                    cfg, daemonOpts.accessPolicy, daemonOpts.readyTimeout);
                if (planRes) {
                    auto plan = std::move(planRes.value());
                    yams::daemon::DaemonClient client(plan.config);
                    yams::daemon::StatusRequest sreq;
                    sreq.detailed = !probeOnly_ && (verbose_ || jsonOutput_);
                    Result<yams::daemon::StatusResponse> st(
                        Error{ErrorCode::Unknown, "uninitialized"});
                    {
                        CliPerfTraceScope statusCallScope("status.daemon_call",
                                                          probeOnly_ ? "probe" : "full");
                        st = co_await client.call(sreq);
                        if (!st) {
                            statusCallScope.setNote("error");
                        }
                    }
                    const auto syncConfig =
                        readMemorySyncConfigSummary(yams::config::get_config_path());
                    std::optional<yams::daemon::MemorySyncResponse> syncResp;
                    if (st && !probeOnly_) {
                        CliPerfTraceScope syncCallScope("status.memory_sync_call", "ok");
                        auto ms = co_await client.call(yams::daemon::MemorySyncRequest{
                            yams::daemon::MemorySyncOperation::Status, {}, {}});
                        if (ms) {
                            syncResp = std::move(ms.value());
                        } else {
                            syncCallScope.setNote("error");
                        }
                    }
                    if (plan.config.singleUseConnections) {
                        client.disconnect();
                    }
                    if (st) {
                        auto s = st.value();
                        if (!explicitDataDir.empty() && !s.dataDir.empty()) {
                            std::error_code ec;
                            const auto served = std::filesystem::weakly_canonical(s.dataDir, ec);
                            const auto wanted =
                                std::filesystem::weakly_canonical(explicitDataDir, ec);
                            if (served != wanted) {
                                const std::string mismatchMsg =
                                    "the daemon on this socket serves " + s.dataDir + ", not " +
                                    explicitDataDir.string();
                                if (probeOnly_ && jsonOutput_) {
                                    emitProbeErrorJson(mismatchMsg);
                                }
                                co_return Error{ErrorCode::InvalidState, mismatchMsg};
                            }
                        }
                        if (probeOnly_) {
                            const std::string reportedDataDir =
                                !s.dataDir.empty()
                                    ? s.dataDir
                                    : (cli_ ? cli_->getDataPath().string() : std::string{});
                            renderProbeStatus(s, reportedDataDir, jsonOutput_, std::cout);
                            if (jsonOutput_) {
                                probeJsonEmitted_ = true;
                            }
                            const std::string lifecycle =
                                s.overallStatus.empty()
                                    ? (s.ready ? "ready" : (s.running ? "starting" : "stopped"))
                                    : s.overallStatus;
                            if (!s.running) {
                                co_return Error{ErrorCode::InvalidState, "daemon is not running"};
                            }
                            if (!s.ready) {
                                co_return Error{ErrorCode::NotInitialized,
                                                "daemon is not ready (" + lifecycle + ")"};
                            }
                            co_return Result<void>();
                        }
                        const std::string reportedDataDir =
                            !s.dataDir.empty()
                                ? s.dataDir
                                : (cli_ ? cli_->getDataPath().string() : std::string{});
                        const auto syncSummary = buildSyncStatusSummary(syncConfig, syncResp);
                        if (jsonOutput_) {
                            renderDaemonStatusJson(s, syncSummary, reportedDataDir, std::cout);
                        } else {
                            renderDaemonStatusText(s, syncSummary, reportedDataDir, verbose_,
                                                   std::cout);
                        }
                        // Handle --corpus flag: fetch and display corpus statistics
                        if (corpusStats_) {
                            try {
                                yams::daemon::GetStatsRequest greq;
                                auto gres = co_await client.call(greq);
                                if (gres) {
                                    auto it = gres.value().additionalStats.find("corpus_stats");
                                    if (it != gres.value().additionalStats.end()) {
                                        if (jsonOutput_) {
                                            // Already JSON, just output it
                                            std::cout << it->second << std::endl;
                                        } else {
                                            // Parse and pretty-print
                                            try {
                                                auto corpusJson = nlohmann::json::parse(it->second);
                                                renderCorpusStatsText(corpusJson, std::cout);
                                            } catch (const std::exception& e) {
                                                std::cout
                                                    << "Error parsing corpus stats: " << e.what()
                                                    << "\n";
                                            }
                                        }
                                    } else {
                                        if (!jsonOutput_) {
                                            std::cout << "\n== CORPUS STATISTICS ==\n";
                                            std::cout
                                                << "Corpus stats not available (daemon may be "
                                                   "initializing)\n";
                                        }
                                    }
                                }
                            } catch (const std::exception& e) {
                                if (!jsonOutput_) {
                                    std::cout << "Error fetching corpus stats: " << e.what()
                                              << "\n";
                                }
                            }
                        }
                        co_return Result<void>();
                    }
                    if (probeOnly_) {
                        if (jsonOutput_) {
                            emitProbeErrorJson(st.error().message);
                        }
                        co_return st.error();
                    }
                    if (st.error().code == ErrorCode::ResourceBusy) {
                        if (jsonOutput_) {
                            nlohmann::json j;
                            j["error"] = st.error().message;
                            j["code"] = "resource_busy";
                            std::cout << j.dump(2) << std::endl;
                        } else {
                            std::cout << st.error().message << "\n";
                        }
                        co_return Result<void>();
                    }
                } else if (probeOnly_) {
                    if (jsonOutput_) {
                        emitProbeErrorJson(planRes.error().message);
                    }
                    co_return planRes.error();
                }
            }
            auto ensured = cli_->ensureStorageInitialized();
            if (!ensured) {
                if (jsonOutput_) {
                    std::cout << nlohmann::json{{"status", "not_initialized"},
                                                {"message", "YAMS not initialized"},
                                                {"dataDir", cli_->getDataPath().string()}}
                                     .dump()
                              << std::endl;
                }
                co_return Error{ErrorCode::NotInitialized,
                                "YAMS is not initialized; run `yams init`"};
            }
            auto store = cli_->getContentStore();
            auto metadataRepo = cli_->getMetadataRepository();
            if (!store || !metadataRepo)
                co_return Error{ErrorCode::NotInitialized, "Failed to access storage components"};
            StatusInfo status = gatherStatusInfo(store, metadataRepo);
            if (jsonOutput_)
                outputJson(status);
            else
                outputText(status);
            // Handle --corpus flag in local mode
            if (corpusStats_ && metadataRepo) {
                try {
                    auto statsResult = metadataRepo->getCorpusStats();
                    if (statsResult) {
                        auto corpusJson = statsResult.value().toJson();
                        if (jsonOutput_) {
                            std::cout << corpusJson.dump(2) << std::endl;
                        } else {
                            renderCorpusStatsText(corpusJson, std::cout);
                        }
                    } else {
                        if (!jsonOutput_) {
                            std::cout << "\n== CORPUS STATISTICS ==\n";
                            std::cout << "Error: " << statsResult.error().message << "\n";
                        }
                    }
                } catch (const std::exception& e) {
                    if (!jsonOutput_) {
                        std::cout << "Error fetching corpus stats: " << e.what() << "\n";
                    }
                }
            }
            co_return Result<void>();
        } catch (const std::exception& e) {
            if (probeOnly_ && jsonOutput_) {
                emitProbeErrorJson(e.what());
            }
            co_return Error{ErrorCode::Unknown, std::string(e.what())};
        }
    }

private:
    void emitProbeErrorJson(std::string_view message, std::string_view dataDir = {}) {
        if (probeJsonEmitted_) {
            return;
        }
        probeJsonEmitted_ = true;
        nlohmann::json j = {{"running", false}, {"ready", false}, {"error", std::string(message)}};
        if (!dataDir.empty()) {
            j["dataDir"] = std::string(dataDir);
        }
        std::cout << j.dump() << std::endl;
    }

    YamsCLI* cli_ = nullptr;
    bool jsonOutput_ = false;
    std::string format_ = "text";
    bool verbose_ = false;
    bool probeOnly_ = false;
    bool probeJsonEmitted_ = false;
    bool corpusStats_ = false;
    // Default to using daemon-reported physical sizes only; do not local-scan unless opted in
    bool noPhysical_ = true;

    // One per command; grouped for reading.
    // NOLINTNEXTLINE(clang-analyzer-optin.performance.Padding)
    struct StatusInfo {
        // Storage
        bool storageHealthy = false;
        uint64_t totalDocuments = 0;
        uint64_t totalSize = 0;
        std::string storagePath;

        // Configuration
        bool configMigrationNeeded = false;
        std::string configVersion;
        std::string configPath;

        // Models
        std::vector<std::string> availableModels;
        bool hasModels = false;

        // Embeddings
        bool autoGenerationEnabled = false;
        uint64_t embeddingCount = 0;
        bool vectorDbHealthy = false;
        size_t vectorDbDim = 0;
        size_t embeddingDim = 0;
        std::string preferredModel;

        // Worker pool (daemon)
        uint64_t workerThreads = 0;
        uint64_t workerActive = 0;
        uint64_t workerQueued = 0;
        uint64_t workerUtilPct = 0;

        // Session watch (daemon)
        bool watchKnown = false;
        bool watchEnabled = false;
        uint64_t watchIntervalMs = 0;

        // Collected advice (built after gathering raw stats)
        yams::cli::RecommendationBuilder advice;
        // Internal legacy warnings gathered conditionally (verbose or critical); will be
        // migrated into advice builder generation path
        std::vector<std::string> legacyWarnings;
    };

    StatusInfo gatherStatusInfo(std::shared_ptr<api::IContentStore> store,
                                std::shared_ptr<metadata::IMetadataRepository> metadataRepo) {
        StatusInfo info;

        // Storage information
        try {
            auto stats = store->getStats();
            info.storageHealthy = true;
            info.totalDocuments = stats.totalObjects;
            info.totalSize = stats.totalBytes;
            info.storagePath = cli_->getDataPath().string();
        } catch (const std::exception& e) {
            info.storageHealthy = false;
            info.legacyWarnings.push_back("Storage access failed: " + std::string(e.what()));
        }

        // Configuration migration status
        try {
            fs::path configPath = yams::config::get_config_path();

            info.configPath = configPath.string();

            config::ConfigMigrator migrator;
            auto needsResult = migrator.needsMigration(configPath);

            if (needsResult) {
                info.configMigrationNeeded = needsResult.value();

                // Get current version
                auto versionResult = migrator.getConfigVersion(configPath);
                if (versionResult) {
                    info.configVersion = versionResult.value().toString();
                } else {
                    info.configVersion = "1.0.0";
                }
            } else {
                // Error checking migration - assume v1 if config exists
                if (fs::exists(configPath)) {
                    info.configMigrationNeeded = true;
                    info.configVersion = "1.0.0 (assumed)";
                } else {
                    info.configMigrationNeeded = false;
                    info.configVersion = "none";
                }
            }
        } catch (const std::exception& e) {
            info.configMigrationNeeded = false;
            info.configVersion = "unknown";
            if (verbose_) {
                info.legacyWarnings.push_back("Config migration check failed: " +
                                              std::string(e.what()));
            }
        }

        // Check available models
        if (cli_) {
            fs::path modelsPath = cli_->getDataPath() / "models";
            if (fs::exists(modelsPath)) {
                for (const auto& entry : fs::directory_iterator(modelsPath)) {
                    if (entry.is_directory()) {
                        fs::path modelFile = entry.path() / "model.onnx";
                        if (fs::exists(modelFile)) {
                            info.availableModels.push_back(entry.path().filename().string());
                        }
                    }
                }
            }
        }
        info.hasModels = !info.availableModels.empty();

        // Check embedding configuration
        std::unique_ptr<vector::EmbeddingService> embeddingService;

        if (store && metadataRepo) {
            embeddingService = std::make_unique<vector::EmbeddingService>(store, metadataRepo,
                                                                          cli_->getDataPath());
        }

        info.autoGenerationEnabled = embeddingService && embeddingService->isAvailable();
        info.preferredModel = info.hasModels ? info.availableModels[0] : "none";

        const auto explicitDataDir =
            (cli_ && cli_->hasExplicitDataDir()) ? cli_->getDataPath() : std::filesystem::path{};
        yams::cli::CliDaemonRequestOptions probeOpts;
        probeOpts.accessPolicy = yams::cli::CliDaemonAccessPolicy::AllowInProcessFallback;
        probeOpts.requestTimeout = std::chrono::seconds(10);
        auto probeCfg =
            yams::cli::build_cli_daemon_client_config(getExecutor(), explicitDataDir, probeOpts);

        auto leaseProbe = yams::cli::acquire_cli_daemon_client_shared_with_fallback(
            probeCfg, probeOpts.accessPolicy);
        if (leaseProbe) {
            auto leaseHandle = std::move(leaseProbe.value());
            auto promProbe = std::make_shared<std::promise<Result<yams::daemon::StatusResponse>>>();
            auto futProbe = promProbe->get_future();
            const bool probeDetailed = verbose_ || jsonOutput_;
            auto workProbe = [leaseHandle, promProbe,
                              probeDetailed]() mutable -> boost::asio::awaitable<void> {
                try {
                    auto& client = **leaseHandle;
                    yams::daemon::StatusRequest sreq;
                    sreq.detailed = probeDetailed;
                    auto sr = co_await client.call(sreq);
                    promProbe->set_value(std::move(sr));
                } catch (const std::exception& e) {
                    promProbe->set_value(Error{ErrorCode::InternalError, e.what()});
                } catch (...) {
                    promProbe->set_value(Error{ErrorCode::InternalError, "unknown daemon error"});
                }
                co_return;
            };
            boost::asio::co_spawn(getExecutor(), workProbe(), boost::asio::detached);
            if (futProbe.wait_for(std::chrono::milliseconds(800)) == std::future_status::ready) {
                auto sres = futProbe.get();
                if (sres) {
                    const auto& s = sres.value();
                    auto itT = s.requestCounts.find("worker_threads");
                    auto itA = s.requestCounts.find("worker_active");
                    auto itQ = s.requestCounts.find("worker_queued");
                    if (itT != s.requestCounts.end())
                        info.workerThreads = itT->second;
                    if (itA != s.requestCounts.end())
                        info.workerActive = itA->second;
                    if (itQ != s.requestCounts.end())
                        info.workerQueued = itQ->second;
                    if (info.workerThreads > 0)
                        info.workerUtilPct =
                            static_cast<uint64_t>((100.0 * static_cast<double>(info.workerActive)) /
                                                  static_cast<double>(info.workerThreads));
                    auto itWatch = s.requestCounts.find("watch_enabled");
                    if (itWatch != s.requestCounts.end()) {
                        info.watchKnown = true;
                        info.watchEnabled = itWatch->second > 0;
                    }
                    auto itWatchInterval = s.requestCounts.find("watch_interval_ms");
                    if (itWatchInterval != s.requestCounts.end()) {
                        info.watchKnown = true;
                        info.watchIntervalMs = itWatchInterval->second;
                    }
                    if (s.vectorDbDim > 0) {
                        info.vectorDbDim = s.vectorDbDim;
                    }
                    if (s.embeddingDim > 0) {
                        info.embeddingDim = s.embeddingDim;
                    }
                }
            }
        }

        // Check vector database status
        try {
            auto dbPath = (cli_->getDataPath() / "vectors.db");
            if (!std::filesystem::exists(dbPath)) {
                // Do not create vectors.db during status; report absence only
                info.vectorDbHealthy = true;
            } else {
                vector::VectorDatabaseConfig vdbConfig;
                vdbConfig.database_path = dbPath.string();
                // Status should never create tables; set to 0 and disable creation
                vdbConfig.embedding_dim = 0;
                vdbConfig.create_if_missing = false;
                auto vectorDb = std::make_unique<vector::VectorDatabase>(vdbConfig);
                if (vectorDb->initialize()) {
                    info.vectorDbHealthy = true;
                    if (vectorDb->tableExists()) {
                        info.embeddingCount = vectorDb->getVectorCount();
                    }
                }
                if (info.vectorDbDim == 0) {
                    if (auto dbDim = vecutil::getDimensionFromDb(dbPath)) {
                        info.vectorDbDim = *dbDim;
                    }
                }
            }
            if (info.embeddingDim == 0 && !info.preferredModel.empty() &&
                info.preferredModel != "none") {
                if (auto modelDim = vecutil::getModelDimensionFromMetadata(cli_->getDataPath(),
                                                                           info.preferredModel)) {
                    info.embeddingDim = *modelDim;
                } else if (auto heurDim =
                               vecutil::getModelDimensionHeuristic(info.preferredModel)) {
                    info.embeddingDim = *heurDim;
                }
            }
        } catch (const std::exception& e) {
            info.vectorDbHealthy = false;
            if (verbose_) {
                info.legacyWarnings.push_back("Vector database check failed: " +
                                              std::string(e.what()));
            }
        }

        // Generate structured recommendations/advice
        generateRecommendations(info);

        return info;
    }

    void generateRecommendations(StatusInfo& info) {
        // Taxonomy codes (STATUS_ prefix) adopted per unified plan
        if (info.configMigrationNeeded) {
            info.advice.warning("STATUS_CONFIG_MIGRATION",
                                "Update configuration: yams config migrate",
                                "New configuration format available");
        }
        if (!info.hasModels) {
            info.advice.warning(
                "STATUS_NO_MODELS",
                "Download an embedding model: yams model --download all-MiniLM-L6-v2",
                "Semantic search and embeddings require a model");
        }
        if (info.hasModels && !info.autoGenerationEnabled) {
            info.advice.info("STATUS_EMB_AUTO_DISABLED",
                             "Embedding service unavailable: yams config embeddings model <name>",
                             "Ingest embeds automatically once a model is configured");
        }
        if (info.totalDocuments > 0 && info.embeddingCount == 0) {
            info.advice.warning(
                "STATUS_EMB_NONE",
                "Generate embeddings for existing documents: yams repair --embeddings",
                "Semantic relevance requires vector representations");
        }
        if (info.totalDocuments > 100 && info.embeddingCount < info.totalDocuments / 2) {
            info.advice.info(
                "STATUS_EMB_LOW_COVERAGE",
                "Many documents lack embeddings - consider running: yams repair --embeddings",
                "Higher coverage improves semantic recall");
        }
        if (const auto dimMismatch = detectVectorDimMismatch(info.vectorDbDim, info.embeddingDim);
            dimMismatch.mismatch) {
            info.advice.warning("STATUS_VECTOR_DIM_MISMATCH",
                                formatVectorDimMismatchHint(dimMismatch.modelDim),
                                "Vector DB dim (" + std::to_string(dimMismatch.dbDim) +
                                    ") does not match embedding model dim (" +
                                    std::to_string(dimMismatch.modelDim) + ")");
        }
        // Promote legacyWarnings into structured advice (Warning severity) preserving message.
        for (const auto& w : info.legacyWarnings) {
            // Map specific known substrings to stable codes; fallback generic.
            std::string code = "STATUS_MISC_WARNING";
            if (w.find("Storage access failed") != std::string::npos)
                code = "STATUS_STORAGE_UNHEALTHY";
            else if (w.find("Config migration check failed") != std::string::npos)
                code = "STATUS_CONFIG_CHECK_FAILED";
            else if (w.find("Vector database check failed") != std::string::npos)
                code = "STATUS_VECTOR_DB_ERROR";
            info.advice.warning(code, w);
        }
    }

    void outputJson(const StatusInfo& info) {
        std::cout << "{\n";
        std::cout << "  \"dataDir\": "
                  << nlohmann::json(cli_ ? cli_->getDataPath().string() : info.storagePath).dump()
                  << ",\n";
        std::cout << "  \"storage\": {\n";
        std::cout << "    \"healthy\": " << (info.storageHealthy ? "true" : "false") << ",\n";
        std::cout << "    \"totalDocuments\": " << info.totalDocuments << ",\n";
        std::cout << "    \"totalSize\": " << info.totalSize << ",\n";
        std::cout << "    \"path\": \"" << info.storagePath << "\"\n";
        std::cout << "  },\n";
        std::cout << "  \"configuration\": {\n";
        std::cout << "    \"migrationNeeded\": " << (info.configMigrationNeeded ? "true" : "false")
                  << ",\n";
        std::cout << "    \"version\": \"" << info.configVersion << "\",\n";
        std::cout << "    \"path\": \"" << info.configPath << "\"\n";
        std::cout << "  },\n";
        std::cout << "  \"models\": {\n";
        std::cout << "    \"available\": [";
        for (size_t i = 0; i < info.availableModels.size(); ++i) {
            if (i > 0)
                std::cout << ", ";
            std::cout << "\"" << info.availableModels[i] << "\"";
        }
        std::cout << "],\n";
        std::cout << "    \"hasModels\": " << (info.hasModels ? "true" : "false") << "\n";
        std::cout << "  },\n";
        const auto dimMismatch = detectVectorDimMismatch(info.vectorDbDim, info.embeddingDim);
        std::cout << "  \"embeddings\": {\n";
        std::cout << "    \"autoGenerationEnabled\": "
                  << (info.autoGenerationEnabled ? "true" : "false") << ",\n";
        std::cout << "    \"embeddingCount\": " << info.embeddingCount << ",\n";
        std::cout << "    \"vectorDbHealthy\": " << (info.vectorDbHealthy ? "true" : "false")
                  << ",\n";
        std::cout << "    \"vector_db_dim\": " << info.vectorDbDim << ",\n";
        std::cout << "    \"embedding_dim\": " << info.embeddingDim << ",\n";
        std::cout << "    \"vector_dim_mismatch\": " << (dimMismatch.mismatch ? "true" : "false")
                  << ",\n";
        std::cout << "    \"preferredModel\": \"" << info.preferredModel << "\"\n";
        std::cout << "  },\n";
        std::cout << "  \"vector_db_dim\": " << info.vectorDbDim << ",\n";
        std::cout << "  \"embedding_dim\": " << info.embeddingDim << ",\n";
        std::cout << "  \"vector_dim_mismatch\": " << (dimMismatch.mismatch ? "true" : "false")
                  << ",\n";
        if (info.watchKnown) {
            std::cout << "  \"watch\": {\n";
            std::cout << "    \"enabled\": " << (info.watchEnabled ? "true" : "false") << ",\n";
            std::cout << "    \"intervalMs\": " << info.watchIntervalMs << "\n";
            std::cout << "  },\n";
        }
        {
            const auto syncCfg = readMemorySyncConfigSummary(
                info.configPath.empty() ? yams::config::get_config_path()
                                        : std::filesystem::path(info.configPath));
            const auto syncSummary = buildSyncStatusSummary(syncCfg, std::nullopt);
            std::cout << "  \"sync\": " << syncSummary.json.dump() << ",\n";
        }
        std::cout << "  \"advice\": " << yams::cli::recommendationsToJson(info.advice) << "\n";
        std::cout << "}\n";
    }

    void outputText(const StatusInfo& info) {
        using namespace yams::cli::ui;

        std::cout << title_banner("YAMS System Status") << "\n\n";

        auto severityLabel = [](std::string label, const char* color, std::string icon) {
            return colorize(icon + " " + std::move(label), color);
        };

        auto humanCount = [](uint64_t value) {
            if (value < 1000)
                return std::to_string(value);
            std::ostringstream oss;
            oss << std::fixed << std::setprecision(value < 10000 ? 1 : 0)
                << static_cast<double>(value) / 1000.0 << "k";
            return oss.str();
        };

        const auto dimMismatch = detectVectorDimMismatch(info.vectorDbDim, info.embeddingDim);
        const bool configWarn = info.configMigrationNeeded;
        const bool modelsWarn = !info.hasModels;
        const bool vectorWarn = !info.vectorDbHealthy || dimMismatch.mismatch;
        const bool storageOk = info.storageHealthy;

        std::vector<Row> overview;
        overview.push_back(
            {severityLabel("Storage", storageOk ? Ansi::GREEN : Ansi::RED, storageOk ? "✓" : "✗"),
             storageOk ? ("Healthy · " + ui::format_bytes(info.totalSize) + " · " +
                          humanCount(info.totalDocuments) + " docs")
                       : std::string("Check logs for storage errors"),
             info.storagePath.empty() ? std::string{} : std::string{"path: " + info.storagePath}});

        overview.push_back(
            {severityLabel("Configuration", configWarn ? Ansi::YELLOW : Ansi::GREEN,
                           configWarn ? "⚠" : "✓"),
             std::string("v") + info.configVersion +
                 (configWarn ? " · migration recommended" : " · up-to-date"),
             info.configPath.empty() ? std::string{} : std::string{"config: " + info.configPath}});

        overview.push_back({severityLabel("Models", modelsWarn ? Ansi::YELLOW : Ansi::GREEN,
                                          modelsWarn ? "⚠" : "✓"),
                            info.hasModels
                                ? (std::to_string(info.availableModels.size()) + " available" +
                                   (info.availableModels.size() > 0
                                        ? " (" +
                                              [&]() {
                                                  std::ostringstream oss;
                                                  for (size_t i = 0;
                                                       i < info.availableModels.size(); ++i) {
                                                      if (i)
                                                          oss << ", ";
                                                      oss << info.availableModels[i];
                                                  }
                                                  return oss.str();
                                              }() +
                                              ")"
                                        : std::string()))
                                : std::string("No embedding models detected"),
                            std::string{}});

        const bool hasEmbeddings = info.embeddingCount > 0;
        const bool embeddingsCritical = (info.totalDocuments > 0 && !hasEmbeddings);
        std::ostringstream embVal;
        embVal << (info.autoGenerationEnabled ? "Auto-build enabled" : "Auto-build disabled");
        if (info.embeddingCount > 0) {
            embVal << " · " << humanCount(info.embeddingCount) << " vectors";
            if (info.totalDocuments > 0) {
                const double coverage =
                    static_cast<double>(info.embeddingCount) /
                    static_cast<double>(std::max<uint64_t>(1, info.totalDocuments));
                embVal << " · " << std::fixed << std::setprecision(0) << (coverage * 100.0)
                       << "% coverage";
            }
        } else if (info.totalDocuments > 0) {
            embVal << " · 0 of " << humanCount(info.totalDocuments) << " documents";
        }

        const char* embeddingColor =
            embeddingsCritical
                ? Ansi::RED
                : ((info.autoGenerationEnabled && hasEmbeddings) ? Ansi::GREEN : Ansi::YELLOW);
        const char* embeddingIcon = embeddingsCritical                              ? "✗"
                                    : (info.autoGenerationEnabled && hasEmbeddings) ? "✓"
                                                                                    : "⚠";

        overview.push_back(
            {severityLabel("Embeddings", embeddingColor, embeddingIcon), embVal.str(),
             info.preferredModel == "none" ? std::string{}
                                           : std::string{"preferred: " + info.preferredModel}});

        if (info.watchKnown) {
            std::ostringstream watchVal;
            watchVal << (info.watchEnabled ? "Enabled" : "Disabled");
            if (info.watchIntervalMs > 0)
                watchVal << " · " << info.watchIntervalMs << "ms";
            const char* watchColor = info.watchEnabled ? Ansi::GREEN : Ansi::YELLOW;
            const char* watchIcon = info.watchEnabled ? "✓" : "⚠";
            overview.push_back(
                {severityLabel("Watch", watchColor, watchIcon), watchVal.str(), std::string{}});
        }

        const auto vdbDisplay = formatVectorDbStatus(info.vectorDbHealthy, info.vectorDbHealthy,
                                                     false, info.vectorDbDim, info.embeddingDim);
        std::string vectorDbText = dimMismatch.mismatch
                                       ? vdbDisplay.text
                                       : (info.vectorDbHealthy ? "Operational" : "Not available");
        overview.push_back({severityLabel("Vector DB", vectorWarn ? Ansi::YELLOW : Ansi::GREEN,
                                          vectorWarn ? "⚠" : "✓"),
                            vectorDbText, std::string{}});

        std::cout << section_header("Overview") << "\n\n";
        render_rows(std::cout, overview);
        // Same untruncated line as the daemon view.
        if (cli_)
            std::cout << "  Data dir     " << cli_->getDataPath().string() << "\n";
        {
            const auto syncCfg = readMemorySyncConfigSummary(
                info.configPath.empty() ? yams::config::get_config_path()
                                        : std::filesystem::path(info.configPath));
            const auto syncSummary = buildSyncStatusSummary(syncCfg, std::nullopt);
            std::cout << "  Sync: " << syncSummary.oneLine << "\n";
        }

        std::vector<Row> worker;
        if (info.workerThreads > 0) {
            std::ostringstream details;
            details << info.workerThreads << " threads · " << info.workerActive << " active · "
                    << info.workerQueued << " queued";
            std::string util = std::to_string(info.workerUtilPct) + "%";
            const char* utilColor = info.workerUtilPct >= 85
                                        ? (info.workerUtilPct >= 95 ? Ansi::RED : Ansi::YELLOW)
                                        : Ansi::GREEN;
            const char* workerIcon = "✓";
            if (info.workerUtilPct >= 95)
                workerIcon = "✗";
            else if (info.workerUtilPct >= 85)
                workerIcon = "⚠";
            worker.push_back({severityLabel("Worker Pool", utilColor, workerIcon),
                              colorize(util, utilColor), details.str()});
        }
        if (!worker.empty()) {
            std::cout << "\n" << section_header("Background Processing") << "\n\n";
            render_rows(std::cout, worker);
        }

        if (!info.advice.empty()) {
            std::cout << "\n" << section_header("Recommendations") << "\n\n";
            yams::cli::printRecommendationsText(info.advice, std::cout);
        }

        std::cout << "\n"
                  << colorize("→ For daemon telemetry run 'yams daemon status -d'", Ansi::DIM)
                  << "\n";

        // Add hint to run doctor if embeddings have issues
        const bool embeddingIssues = !info.vectorDbHealthy ||
                                     (info.totalDocuments > 0 && info.embeddingCount == 0) ||
                                     !info.autoGenerationEnabled;
        if (embeddingIssues) {
            std::cout << colorize("→ For configuration issues run 'yams doctor'", Ansi::YELLOW)
                      << "\n";
        }
    }
};

// Factory function
std::unique_ptr<ICommand> createStatusCommand() {
    return std::make_unique<StatusCommand>();
}

} // namespace yams::cli
