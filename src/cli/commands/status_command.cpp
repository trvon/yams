// pi-lens-ignore: fatal error
#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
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
#include <atomic>
#include <chrono>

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
#include <yams/profiling.h>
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
                            const std::string lifecycle =
                                s.overallStatus.empty()
                                    ? (s.ready ? "ready" : (s.running ? "starting" : "stopped"))
                                    : s.overallStatus;
                            if (jsonOutput_) {
                                nlohmann::json j = {
                                    {"running", s.running},
                                    {"ready", s.ready},
                                    {"lifecycle_state", lifecycle},
                                    {"version", s.version},
                                    {"uptimeSeconds", s.uptimeSeconds},
                                    {"activeConnections", s.activeConnections},
                                    {"memoryUsageMb", s.memoryUsageMb},
                                    {"cpuUsagePercent", s.cpuUsagePercent},
                                };
                                if (!reportedDataDir.empty()) {
                                    j["dataDir"] = reportedDataDir;
                                }
                                probeJsonEmitted_ = true;
                                std::cout << j.dump() << std::endl;
                            } else {
                                std::cout << "daemon=" << lifecycle
                                          << " ready=" << (s.ready ? "true" : "false")
                                          << " uptime=" << s.uptimeSeconds << "s"
                                          << " conn=" << s.activeConnections << std::endl;
                            }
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
                        auto getCount = [&](const char* key) -> uint64_t {
                            auto it = s.requestCounts.find(key);
                            return it != s.requestCounts.end() ? it->second : 0ULL;
                        };
                        const auto snapshotAgeMs = getCount("status_snapshot_age_ms");
                        const auto snapshotStale = getCount("status_snapshot_stale") != 0;
                        const auto detailAgeMs = getCount("status_detail_age_ms");
                        const auto detailStale = getCount("status_detail_stale") != 0;
                        const auto detailAvailable = getCount("status_detail_available") != 0;
                        const auto searchMetrics = effectiveSearchMetrics(s);
                        const auto syncSummary = buildSyncStatusSummary(syncConfig, syncResp);
                        std::string waitingSummary;
                        if (jsonOutput_) {
                            nlohmann::json j;
                            j["running"] = s.running;
                            j["ready"] = s.ready;
                            j["lifecycle_state"] =
                                s.overallStatus.empty()
                                    ? (s.ready ? "ready" : (s.running ? "starting" : "stopped"))
                                    : s.overallStatus;
                            j["version"] = s.version;
                            j["uptimeSeconds"] = s.uptimeSeconds;
                            j["requestsProcessed"] = s.requestsProcessed;
                            if (!reportedDataDir.empty())
                                j["dataDir"] = reportedDataDir;
                            if (!s.metadataDbPath.empty())
                                j["metadataDbPath"] = s.metadataDbPath;
                            if (!s.vectorDbPath.empty())
                                j["vectorDbPath"] = s.vectorDbPath;
                            j["activeConnections"] = s.activeConnections;
                            j["maxConnections"] = s.maxConnections;
                            j["connectionSlotsFree"] = s.connectionSlotsFree;
                            j["oldestConnectionAge"] = s.oldestConnectionAge;
                            j["forcedCloseCount"] = s.forcedCloseCount;
                            j["memoryUsageMb"] = s.memoryUsageMb;
                            j["cpuUsagePercent"] = s.cpuUsagePercent;
                            {
                                nlohmann::json mem = nlohmann::json::object();
                                mem["usageMb"] = s.memoryUsageMb;
                                if (s.governorRssBytes > 0) {
                                    mem["governor_rss_bytes"] = s.governorRssBytes;
                                }
                                for (const auto& [key, value] : s.requestCounts) {
                                    static const std::string prefix{"status_mem_"};
                                    if (key.rfind(prefix, 0) == 0) {
                                        mem[key.substr(prefix.size())] = value;
                                    }
                                }
                                if (mem.size() > 1 || mem.contains("governor_rss_bytes")) {
                                    j["memory"] = std::move(mem);
                                }
                            }
                            {
                                nlohmann::json diag = nlohmann::json::object();
                                for (const auto& [key, value] : s.requestCounts) {
                                    static const std::string prefix{"status_diag_"};
                                    if (key.rfind(prefix, 0) == 0) {
                                        diag[key.substr(prefix.size())] = value;
                                    }
                                }
                                if (!diag.empty()) {
                                    j["diagnostics"] = std::move(diag);
                                }
                            }
                            {
                                // WAL data-system optics (detailed): WALManager counters.
                                nlohmann::json wal = nlohmann::json::object();
                                const uint64_t walTx = getCount("wal_active_transactions");
                                const uint64_t walPending = getCount("wal_pending_entries");
                                const uint64_t walTotal = getCount("wal_total_entries");
                                const uint64_t walBytes = getCount("wal_total_bytes");
                                const uint64_t walLogs = getCount("wal_log_file_count");
                                if (walTx > 0 || walPending > 0 || walTotal > 0 || walBytes > 0 ||
                                    walLogs > 0) {
                                    wal["active_transactions"] = walTx;
                                    wal["pending_entries"] = walPending;
                                    wal["total_entries"] = walTotal;
                                    wal["total_bytes"] = walBytes;
                                    wal["log_file_count"] = walLogs;
                                    j["wal"] = std::move(wal);
                                }
                            }
                            if (s.retryAfterMs > 0)
                                j["retryAfterMs"] = s.retryAfterMs;
                            j["statusSnapshotAgeMs"] = snapshotAgeMs;
                            j["statusSnapshotStale"] = snapshotStale;
                            j["statusDetailAgeMs"] = detailAgeMs;
                            j["statusDetailStale"] = detailStale;
                            j["statusDetailAvailable"] = detailAvailable;
                            j["fsmTransitions"] = s.fsmTransitions;
                            j["fsmHeaderReads"] = s.fsmHeaderReads;
                            j["fsmPayloadReads"] = s.fsmPayloadReads;
                            j["fsmPayloadWrites"] = s.fsmPayloadWrites;
                            j["fsmBytesSent"] = s.fsmBytesSent;
                            j["fsmBytesReceived"] = s.fsmBytesReceived;
                            j["muxActiveHandlers"] = s.muxActiveHandlers;
                            j["muxQueuedBytes"] = s.muxQueuedBytes;
                            j["muxWriterBudgetBytes"] = s.muxWriterBudgetBytes;
                            j["ipcPoolSize"] = s.ipcPoolSize;
                            j["ioPoolSize"] = s.ioPoolSize;
                            {
                                nlohmann::json worker = nlohmann::json::object();
                                worker["threads"] = getCount("worker_threads");
                                worker["active"] = getCount("worker_active");
                                worker["queued"] = getCount("worker_queued");
                                j["worker"] = std::move(worker);
                            }
                            {
                                nlohmann::json pools = nlohmann::json::object();
                                pools["ipc"] = s.ipcPoolSize;
                                pools["io"] = s.ioPoolSize;
                                j["pools"] = std::move(pools);
                            }
                            // Resource Governor metrics
                            if (s.governorBudgetBytes > 0) {
                                nlohmann::json gov = nlohmann::json::object();
                                gov["rssBytes"] = s.governorRssBytes;
                                gov["budgetBytes"] = s.governorBudgetBytes;
                                const char* levelNames[] = {"normal", "warning", "critical",
                                                            "emergency"};
                                uint8_t lvl =
                                    std::min(s.governorPressureLevel, static_cast<uint8_t>(3));
                                gov["pressureLevel"] = levelNames[lvl];
                                gov["pressureLevelNum"] = s.governorPressureLevel;
                                gov["headroomPct"] = s.governorHeadroomPct;
                                j["governor"] = std::move(gov);
                            }
                            if (!s.hostPressureSource.empty()) {
                                nlohmann::json host = nlohmann::json::object();
                                host["source"] = s.hostPressureSource;
                                host["elevated"] = s.hostPressureElevated;
                                host["cpuSomeAvg10"] = s.hostCpuPressurePct;
                                host["ioSomeAvg10"] = s.hostIoPressurePct;
                                host["memorySomeAvg10"] = s.hostMemoryPressurePct;
                                host["loadPerCpu"] = s.hostLoadPerCpu;
                                host["deferred"] = s.deferredBackgroundWork;
                                j["host_pressure"] = std::move(host);
                            }
                            // ONNX concurrency metrics
                            if (s.onnxTotalSlots > 0) {
                                nlohmann::json onnx = nlohmann::json::object();
                                onnx["totalSlots"] = s.onnxTotalSlots;
                                onnx["usedSlots"] = s.onnxUsedSlots;
                                onnx["glinerUsed"] = s.onnxGlinerUsed;
                                onnx["embedUsed"] = s.onnxEmbedUsed;
                                onnx["rerankerUsed"] = s.onnxRerankerUsed;
                                j["onnxConcurrency"] = std::move(onnx);
                            }
                            if (!s.readinessStates.empty()) {
                                nlohmann::json rj = nlohmann::json::object();
                                bool pluginsDegraded = false;
                                bool embeddingDegraded = false;
                                for (const auto& [k, v] : s.readinessStates) {
                                    rj[k] = v;
                                    if (k == std::string("plugins_degraded"))
                                        pluginsDegraded = v;
                                    if (k == std::string("embedding_degraded"))
                                        embeddingDegraded = v;
                                }
                                j["readiness"] = std::move(rj);
                                // Convenience summary for clients
                                nlohmann::json dj = nlohmann::json::object();
                                dj["plugins"] = pluginsDegraded;
                                dj["embedding"] = embeddingDegraded;
                                j["degraded"] = std::move(dj);
                            }
                            if (!s.initProgress.empty()) {
                                nlohmann::json pj = nlohmann::json::object();
                                for (const auto& [k, v] : s.initProgress)
                                    pj[k] = v;
                                j["initProgress"] = std::move(pj);
                            }
                            if (!s.providers.empty()) {
                                nlohmann::json pv = nlohmann::json::array();
                                for (const auto& p : s.providers) {
                                    nlohmann::json rec;
                                    rec["name"] = p.name;
                                    rec["ready"] = p.ready;
                                    rec["degraded"] = p.degraded;
                                    rec["error"] = p.error;
                                    rec["models_loaded"] = p.modelsLoaded;
                                    rec["is_provider"] = p.isProvider;
                                    if (!p.interfaces.empty()) {
                                        rec["interfaces"] = p.interfaces;
                                    }
                                    if (!p.capabilities.empty()) {
                                        rec["capabilities"] = p.capabilities;
                                    }
                                    pv.push_back(std::move(rec));
                                }
                                j["plugins"] = std::move(pv);
                            }
                            {
                                nlohmann::json caps = nlohmann::json::object();
                                caps["content_extractors_loaded"] =
                                    getCount("content_extractors_loaded");
                                caps["entity_extractors_loaded"] =
                                    getCount("entity_extractors_loaded");
                                caps["title_extractor_enabled"] =
                                    getCount("title_extractor_enabled") != 0;
                                caps["plugin_skipped_count"] = getCount("plugin_skipped_count");
                                // The *_ready fields are kept for existing scripts; they say
                                // whether each extractor kind is loaded.
                                caps["content_extractors_ready"] =
                                    getCount("content_extractors_loaded") > 0;
                                caps["entity_extractors_ready"] =
                                    getCount("entity_extractors_loaded") > 0;
                                caps["title_extractor_ready"] =
                                    getCount("title_extractor_enabled") != 0;
                                caps["plugin_warnings_present"] =
                                    getCount("plugin_skipped_count") > 0;
                                j["capabilities"] = std::move(caps);
                            }
                            if (!s.skippedPlugins.empty()) {
                                nlohmann::json skipped = nlohmann::json::array();
                                for (const auto& sp : s.skippedPlugins) {
                                    skipped.push_back({{"path", sp.path}, {"reason", sp.reason}});
                                }
                                j["skippedPlugins"] = std::move(skipped);
                            }
                            // Include storage stats: render only daemon-provided counts (no local
                            // scans). Prefer authoritative metadata counts; fallback to storage
                            // object count.
                            uint64_t docs = getCount("documents_total");
                            if (docs == 0)
                                docs = getCount("storage_documents");
                            uint64_t idxDocs = getCount("documents_indexed");
                            uint64_t logical = getCount("storage_logical_bytes");
                            uint64_t physical = getCount("physical_total_bytes");
                            if (physical == 0)
                                physical = getCount("storage_physical_bytes");
                            uint64_t dedupSaved = getCount("cas_dedup_saved_bytes");

                            if (docs > 0)
                                j["totalDocuments"] = docs;
                            if (idxDocs > 0)
                                j["indexedDocuments"] = idxDocs;
                            j["logicalBytes"] = logical;
                            if (physical > 0)
                                j["physicalBytes"] = physical;
                            if (physical > 0 && logical > 0) {
                                uint64_t spaceSaved =
                                    (logical > physical) ? (logical - physical) : 0ULL;
                                double spaceSavedPct = static_cast<double>(spaceSaved) * 100.0 /
                                                       static_cast<double>(logical);
                                if (spaceSaved > 0)
                                    j["spaceSavingsBytes"] = spaceSaved;
                                j["spaceSavingsPercent"] = spaceSavedPct;
                            }
                            if (dedupSaved > 0)
                                j["deduplicatedBytes"] = dedupSaved;

                            const auto disk = extractStoragePressure(s);
                            nlohmann::json diskJson;
                            diskJson["pressure"] = storage::toString(disk.level);
                            if (disk.capacityBytes)
                                diskJson["capacity_bytes"] = *disk.capacityBytes;
                            if (disk.availableBytes)
                                diskJson["available_bytes"] = *disk.availableBytes;
                            diskJson["warning_free_percent"] = disk.warningFreePercent;
                            diskJson["minimum_write_admission_bytes"] =
                                disk.minimumWriteAdmissionBytes;
                            diskJson["emergency_reserve_bytes"] = disk.emergencyReserveBytes;
                            j["storage"] = std::move(diskJson);

                            // Embedding runtime telemetry (daemon)
                            {
                                const auto dimMismatch =
                                    detectVectorDimMismatch(s.vectorDbDim, s.embeddingDim);
                                nlohmann::json er = nlohmann::json::object();
                                er["available"] = s.embeddingAvailable;
                                er["backend"] = s.embeddingBackend;
                                er["model"] = s.embeddingModel;
                                er["path"] = s.embeddingModelPath;
                                er["dim"] = s.embeddingDim;
                                er["embedding_dim"] = s.embeddingDim;
                                er["vector_db_dim"] = s.vectorDbDim;
                                er["vector_dim_mismatch"] = dimMismatch.mismatch;
                                er["intra_threads"] = s.embeddingThreadsIntra;
                                er["inter_threads"] = s.embeddingThreadsInter;
                                j["embedding"] = std::move(er);
                                j["embedding_dim"] = s.embeddingDim;
                                j["vector_db_dim"] = s.vectorDbDim;
                                j["vector_dim_mismatch"] = dimMismatch.mismatch;
                            }
                            {
                                nlohmann::json sr = nlohmann::json::object();
                                sr["active"] = searchMetrics.active;
                                sr["queued"] = searchMetrics.queued;
                                sr["executed"] = searchMetrics.executed;
                                sr["cache_hit_rate"] = searchMetrics.cacheHitRate;
                                sr["avg_latency_us"] = searchMetrics.avgLatencyUs;
                                sr["concurrency_limit"] = searchMetrics.concurrencyLimit;
                                sr["automatic_rebuilds"] = s.searchAutomaticRebuildsEnabled;
                                sr["automatic_rebuilds_source"] = s.searchAutomaticRebuildsSource;
                                j["search"] = std::move(sr);
                            }
                            if (!s.runtimeTuning.empty()) {
                                j["runtime_tuning"] = s.runtimeTuning;
                            }
                            // Search tuning state (corpus-aware FSM)
                            if (!s.searchTuningState.empty()) {
                                nlohmann::json tuning = nlohmann::json::object();
                                tuning["state"] = s.searchTuningState;
                                if (!s.searchTuningReason.empty()) {
                                    tuning["reason"] = s.searchTuningReason;
                                }
                                if (!s.searchTuningParams.empty()) {
                                    nlohmann::json params = nlohmann::json::object();
                                    for (const auto& [k, v] : s.searchTuningParams) {
                                        params[k] = v;
                                    }
                                    tuning["params"] = std::move(params);
                                }
                                j["searchTuning"] = std::move(tuning);
                            }
                            // Post-ingest gauges (from requestCounts)
                            {
                                nlohmann::json pj;
                                pj["threads"] = getCount("post_ingest_threads");
                                pj["queued"] = getCount("post_ingest_queued");
                                pj["inflight"] = getCount("post_ingest_inflight");
                                pj["capacity"] = getCount("post_ingest_capacity");
                                // High-priority queue used for repair/stuck-doc recovery
                                {
                                    nlohmann::json rpc;
                                    rpc["queued"] = getCount("post_ingest_rpc_queued");
                                    rpc["capacity"] = getCount("post_ingest_rpc_capacity");
                                    rpc["max_per_batch"] =
                                        getCount("post_ingest_rpc_max_per_batch");
                                    pj["rpc"] = std::move(rpc);
                                }
                                pj["rate_sec_ema"] = getCount("post_ingest_rate_sec_ema");
                                pj["latency_ms_ema"] = getCount("post_ingest_latency_ms_ema");
                                // Per-stage breakdown
                                nlohmann::json stages;
                                stages["extraction_inflight"] = getCount("extraction_inflight");
                                stages["extraction_limit"] = getCount("post_extraction_limit");
                                stages["kg_inflight"] = getCount("kg_inflight");
                                stages["kg_limit"] = getCount("post_kg_limit");
                                stages["kg_queued"] = getCount("kg_queued");
                                if (getCount("kg_jobs_capacity") > 0) {
                                    stages["kg_channel_depth"] = getCount("kg_jobs_depth");
                                    stages["kg_channel_capacity"] = getCount("kg_jobs_capacity");
                                    stages["kg_channel_fill_pct"] = getCount("kg_jobs_fill_pct");
                                    stages["backpressure_rejects"] =
                                        getCount("post_ingest_backpressure_rejects");
                                }
                                // Entity extraction metrics (external plugins like Ghidra)
                                stages["entity_inflight"] = getCount("entity_inflight");
                                stages["entity_limit"] = getCount("post_entity_limit");
                                stages["entity_queued"] = getCount("entity_queued");
                                stages["entity_consumed"] = getCount("entity_consumed");
                                stages["entity_dropped"] = getCount("entity_dropped");
                                pj["stages"] = std::move(stages);
                                pj["deferred_queue_depth"] = getCount("deferred_queue_depth");
                                j["post_ingest"] = std::move(pj);
                            }
                            j["sync"] = syncSummary.json;
                            std::cout << j.dump(2) << std::endl;
                        } else {
                            using namespace yams::cli::ui;
                            std::cout << title_banner("DAEMON STATUS") << "\n\n";

                            std::vector<Row> overview;
                            // State with indicator
                            std::string stateStr = s.overallStatus.empty()
                                                       ? (s.ready     ? "Ready"
                                                          : s.running ? "Starting"
                                                                      : "Stopped")
                                                       : s.overallStatus;
                            bool stateOk = (stateStr == "Ready" || stateStr == "ready");
                            std::string stateIcon = stateOk ? "✓ " : "⚠ ";
                            overview.push_back({"State",
                                                colorize(stateIcon + stateStr,
                                                         stateOk ? Ansi::GREEN : Ansi::YELLOW),
                                                ""});
                            overview.push_back({"Version", s.version, ""});
                            overview.push_back({"Uptime", format_duration(s.uptimeSeconds), ""});
                            std::ostringstream connInfo;
                            connInfo << s.activeConnections << "/" << s.maxConnections << " active";
                            if (s.connectionSlotsFree > 0)
                                connInfo << ", " << s.connectionSlotsFree << " free";
                            if (s.oldestConnectionAge > 0)
                                connInfo << ", oldest " << s.oldestConnectionAge << "s";
                            overview.push_back({"Connections", connInfo.str(), ""});
                            overview.push_back(
                                {"Requests", std::to_string(s.requestsProcessed), ""});
                            if (s.retryAfterMs > 0) {
                                overview.push_back(
                                    {"Backpressure",
                                     colorize(std::to_string(s.retryAfterMs) + "ms cooldown",
                                              Ansi::YELLOW),
                                     ""});
                            }
                            std::cout << section_header("Overview") << "\n\n";
                            render_rows(std::cout, overview);
                            // Paths are useful only in full, so this line is never truncated.
                            if (!reportedDataDir.empty())
                                std::cout << "  Data dir     " << reportedDataDir << "\n";
                            std::cout << "  Sync: " << syncSummary.oneLine << "\n";

                            // Resources with progress bars
                            std::cout << "\n" << section_header("Resources") << "\n\n";
                            std::vector<Row> resources;
                            std::ostringstream cpuVal;
                            cpuVal << std::fixed << std::setprecision(1) << s.cpuUsagePercent
                                   << "%";
                            resources.push_back({"CPU", cpuVal.str(), ""});
                            resources.push_back(
                                {"Memory", std::to_string((int)s.memoryUsageMb) + " MB", ""});
                            {
                                const uint64_t footprintBytes =
                                    getCount("status_mem_phys_footprint_bytes");
                                const uint64_t rssBytes = getCount("status_mem_rss_bytes");
                                const uint64_t mallocBytes =
                                    getCount("status_mem_malloc_allocated_bytes");
                                std::ostringstream memDetail;
                                bool first = true;
                                auto appendMb = [&](std::string_view label, uint64_t bytes) {
                                    if (bytes == 0) {
                                        return;
                                    }
                                    if (!first) {
                                        memDetail << " · ";
                                    }
                                    first = false;
                                    memDetail << label << "=" << (bytes / (1024ULL * 1024ULL))
                                              << " MB";
                                };
                                appendMb("footprint", footprintBytes);
                                appendMb("rss", rssBytes);
                                appendMb("malloc", mallocBytes);
                                if (!first) {
                                    resources.push_back({"Memory Detail", memDetail.str(), ""});
                                }
                            }
                            {
                                const uint64_t mslEnabled = getCount("status_diag_msl_enabled");
                                const uint64_t sampleUs = getCount("status_diag_memory_sample_us");
                                const uint64_t allocUs =
                                    getCount("status_diag_allocator_sample_us");
                                const uint64_t logBytes =
                                    getCount("status_diag_msl_stack_log_bytes");
                                const uint64_t logFiles =
                                    getCount("status_diag_msl_stack_log_files");
                                uint64_t logWarnBytes =
                                    getCount("status_diag_msl_stack_log_warn_bytes");
                                if (logWarnBytes == 0) {
                                    logWarnBytes = 2ULL * 1024ULL * 1024ULL * 1024ULL;
                                }
                                if (mslEnabled || sampleUs || allocUs || logBytes || logFiles) {
                                    std::ostringstream diag;
                                    bool first = true;
                                    auto append = [&](std::string_view text) {
                                        if (!first) {
                                            diag << " · ";
                                        }
                                        first = false;
                                        diag << text;
                                    };
                                    if (mslEnabled) {
                                        append("MSL on");
                                    }
                                    if (sampleUs) {
                                        append("mem_probe=" + std::to_string(sampleUs) + "µs");
                                    }
                                    if (allocUs) {
                                        append("alloc_probe=" + std::to_string(allocUs) + "µs");
                                    }
                                    if (logFiles || logBytes) {
                                        append("stack_logs=" +
                                               std::to_string(logBytes / (1024ULL * 1024ULL)) +
                                               " MB/" + std::to_string(logFiles) + " files");
                                    }
                                    const bool logPressure =
                                        logBytes >= logWarnBytes && logWarnBytes > 0;
                                    resources.push_back(
                                        {"Memory Diagnostics",
                                         severity_text(logPressure ? Severity::Warn
                                                                   : Severity::Good,
                                                       diag.str(), true),
                                         logPressure ? "restart after profiling; use memory profile"
                                                     : ""});
                                }
                            }
                            resources.push_back({"Pools",
                                                 "ipc=" + std::to_string(s.ipcPoolSize) +
                                                     " io=" + std::to_string(s.ioPoolSize),
                                                 ""});
                            // Worker pool with progress bar
                            uint64_t threads = getCount("worker_threads");
                            uint64_t active = getCount("worker_active");
                            uint64_t queued = getCount("worker_queued");
                            if (threads > 0) {
                                double workerFrac =
                                    static_cast<double>(active) / static_cast<double>(threads);
                                std::string workerBar = progress_with_stats(
                                    workerFrac, 10, {{active, threads}}, "active");
                                if (queued > 0)
                                    workerBar += " · " + std::to_string(queued) + " queued";
                                resources.push_back({"Workers", workerBar, ""});
                            }
                            render_rows(std::cout, resources);

                            // Search metrics
                            std::cout << "\n" << section_header("Search") << "\n\n";
                            std::vector<Row> searchRows;
                            std::ostringstream searchVal;
                            searchVal << searchMetrics.active << " active · "
                                      << searchMetrics.queued << " queued";
                            searchRows.push_back({"Queries", searchVal.str(), ""});
                            std::ostringstream searchPerf;
                            searchPerf << std::fixed << std::setprecision(1)
                                       << (searchMetrics.cacheHitRate * 100.0) << "% cache · "
                                       << searchMetrics.avgLatencyUs << "µs latency";
                            searchRows.push_back({"Performance", searchPerf.str(), ""});
                            if (searchMetrics.concurrencyLimit > 0) {
                                searchRows.push_back(
                                    {"Concurrency", std::to_string(searchMetrics.concurrencyLimit),
                                     ""});
                            }
                            // Search tuning state (corpus-aware FSM)
                            if (!s.searchTuningState.empty()) {
                                std::ostringstream tuneVal;
                                tuneVal << s.searchTuningState;
                                if (!s.searchTuningReason.empty())
                                    tuneVal << " (" << s.searchTuningReason << ")";
                                searchRows.push_back({"Tuning", tuneVal.str(), ""});
                            }
                            std::string maintenance = s.searchAutomaticRebuildsEnabled
                                                          ? "automatic rebuilds enabled"
                                                          : "automatic rebuilds disabled";
                            if (!s.searchAutomaticRebuildsSource.empty()) {
                                maintenance += " (" + s.searchAutomaticRebuildsSource + ")";
                            }
                            searchRows.push_back({"Maintenance", std::move(maintenance), ""});
                            render_rows(std::cout, searchRows);

                            if (!s.runtimeTuning.empty()) {
                                std::cout << "\n" << section_header("Runtime Tuning") << "\n\n";
                                std::vector<Row> tuningRows;
                                for (const auto& [key, value] : s.runtimeTuning) {
                                    if (key.ends_with(".source")) {
                                        continue;
                                    }
                                    const auto source = s.runtimeTuning.find(key + ".source");
                                    tuningRows.push_back({key, value,
                                                          source == s.runtimeTuning.end()
                                                              ? std::string{}
                                                              : source->second});
                                }
                                render_rows(std::cout, tuningRows);
                            }

                            // Resource Governor with progress bar
                            if (s.governorBudgetBytes > 0) {
                                std::cout << "\n" << section_header("Resource Governor") << "\n\n";
                                std::vector<Row> governor;
                                const char* levelNames[] = {"Normal", "Warning", "Critical",
                                                            "Emergency"};
                                uint8_t lvl =
                                    std::min(s.governorPressureLevel, static_cast<uint8_t>(3));
                                double memFrac = static_cast<double>(s.governorRssBytes) /
                                                 static_cast<double>(s.governorBudgetBytes);
                                uint64_t memMb = s.governorRssBytes / (1024ULL * 1024);
                                uint64_t budgetMb = s.governorBudgetBytes / (1024ULL * 1024);
                                std::string memBar =
                                    progress_with_stats(memFrac, 10, {{memMb, budgetMb}}, "MB");
                                std::string indicator = (lvl == 0)   ? " ✓"
                                                        : (lvl == 1) ? " ⚠"
                                                                     : " ✗";
                                governor.push_back(
                                    {"Memory", memBar + indicator + " " + levelNames[lvl], ""});
                                governor.push_back(
                                    {"Headroom", std::to_string(s.governorHeadroomPct) + "%", ""});
                                if (s.onnxTotalSlots > 0) {
                                    double onnxFrac = static_cast<double>(s.onnxUsedSlots) /
                                                      static_cast<double>(s.onnxTotalSlots);
                                    std::string onnxBar = progress_with_stats(
                                        onnxFrac, 8, {{s.onnxUsedSlots, s.onnxTotalSlots}},
                                        "slots");
                                    governor.push_back({"ONNX", onnxBar, ""});
                                }
                                render_rows(std::cout, governor);
                            }
                            // Storage & Embeddings section
                            std::cout << "\n" << section_header("Storage & Embeddings") << "\n\n";
                            std::vector<Row> storageRows;
                            try {
                                uint64_t docs = 0, logical = 0, physical = 0, indexed = 0,
                                         embedded = 0, vectorCount = 0;
                                auto itDocsTotal = s.requestCounts.find("documents_total");
                                if (itDocsTotal != s.requestCounts.end()) {
                                    docs = itDocsTotal->second;
                                } else {
                                    auto itDocs = s.requestCounts.find("storage_documents");
                                    if (itDocs != s.requestCounts.end())
                                        docs = itDocs->second;
                                }
                                auto itIndexed = s.requestCounts.find("documents_indexed");
                                if (itIndexed != s.requestCounts.end())
                                    indexed = itIndexed->second;
                                auto itEmbedded = s.requestCounts.find("documents_embedded");
                                if (itEmbedded != s.requestCounts.end())
                                    embedded = itEmbedded->second;
                                auto itVectors = s.requestCounts.find("vector_count");
                                if (itVectors != s.requestCounts.end())
                                    vectorCount = itVectors->second;
                                auto itLogical = s.requestCounts.find("storage_logical_bytes");
                                if (itLogical != s.requestCounts.end())
                                    logical = itLogical->second;
                                auto itPhysical = s.requestCounts.find("storage_physical_bytes");
                                if (itPhysical != s.requestCounts.end())
                                    physical = itPhysical->second;

                                std::ostringstream docVal;
                                docVal << docs << " documents";
                                if (indexed > 0)
                                    docVal << " · " << indexed << " indexed";
                                if (embedded > 0)
                                    docVal << " · " << embedded << " embedded";
                                storageRows.push_back({"Documents", docVal.str(), ""});

                                std::ostringstream sizeVal;
                                sizeVal << "logical " << format_bytes(logical);
                                if (physical > 0)
                                    sizeVal << " · physical " << format_bytes(physical);
                                storageRows.push_back({"Size", sizeVal.str(), ""});

                                const auto disk = extractStoragePressure(s);
                                std::ostringstream diskValue;
                                diskValue << storage::toString(disk.level);
                                if (disk.availableBytes) {
                                    diskValue << " · " << format_bytes(*disk.availableBytes)
                                              << " free";
                                }
                                if (disk.capacityBytes) {
                                    diskValue << " / " << format_bytes(*disk.capacityBytes);
                                }
                                storageRows.push_back({"Disk", diskValue.str(), ""});

                                // Embedding coverage progress bar (doc-level)
                                if (docs > 0 && embedded > 0) {
                                    double embFrac =
                                        static_cast<double>(embedded) / static_cast<double>(docs);
                                    std::string embBar =
                                        progress_with_stats(embFrac, 10, {{embedded, docs}});
                                    storageRows.push_back({"Embeddings", embBar, ""});
                                }

                                if (vectorCount > 0) {
                                    storageRows.push_back(
                                        {"Vectors", std::to_string(vectorCount) + " rows", ""});
                                }

                                const auto dimMismatch =
                                    detectVectorDimMismatch(s.vectorDbDim, s.embeddingDim);
                                if (dimMismatch.mismatch) {
                                    const auto vdb = formatVectorDbStatus(
                                        s.vectorDbReady, s.vectorDbInitAttempted, false,
                                        s.vectorDbDim, s.embeddingDim);
                                    storageRows.push_back(
                                        {"Vector DB", severity_text(Severity::Warn, vdb.text, true),
                                         ""});
                                }
                            } catch (...) {
                                storageRows.push_back({"Storage", "Error reading stats", ""});
                            }
                            render_rows(std::cout, storageRows);
                            if (const auto dimMismatch =
                                    detectVectorDimMismatch(s.vectorDbDim, s.embeddingDim);
                                dimMismatch.mismatch) {
                                std::cout << "\n"
                                          << colorize("• Vector dim mismatch: " +
                                                          formatVectorDimMismatchHint(
                                                              dimMismatch.modelDim),
                                                      Ansi::YELLOW)
                                          << "\n";
                            }

                            // Post-ingest pipeline summary (show when there's activity)
                            uint64_t piq = getCount("post_ingest_queued");
                            uint64_t pii = getCount("post_ingest_inflight");
                            uint64_t piCap = getCount("post_ingest_capacity");
                            uint64_t deferredDepth = getCount("deferred_queue_depth");
                            if (piq > 0 || pii > 0 || deferredDepth > 0) {
                                std::cout << "\n"
                                          << section_header("Post-Ingest Pipeline") << "\n\n";
                                std::vector<Row> postRows;
                                double qFrac = piCap > 0 ? static_cast<double>(piq) /
                                                               static_cast<double>(piCap)
                                                         : 0.0;
                                std::string qBar = progress_with_stats(qFrac, 10, {{piq, piCap}});
                                postRows.push_back({"Queue", qBar, ""});
                                if (pii > 0)
                                    postRows.push_back(
                                        {"Inflight", std::to_string(pii) + " active", ""});
                                if (deferredDepth > 0)
                                    postRows.push_back(
                                        {"Deferred",
                                         std::to_string(deferredDepth) + " pending adds", ""});
                                render_rows(std::cout, postRows);
                            }

                            // Embedding runtime summary (prefer readiness when daemon omits fields)
                            bool embedAvail = s.embeddingAvailable;
                            auto embeddingReady =
                                s.readinessStates.find("vector_embeddings_available");
                            if (embeddingReady != s.readinessStates.end())
                                embedAvail = embeddingReady->second;

                            // Plugins & Embeddings section
                            bool hasPlugins = !s.providers.empty();
                            bool hasEmbeddingInfo = !s.embeddingBackend.empty() ||
                                                    !s.embeddingModel.empty() || s.embeddingDim > 0;
                            const auto contentExtractorCount =
                                getCount("content_extractors_loaded");
                            const auto entityExtractorCount = getCount("entity_extractors_loaded");
                            const bool titleExtractorEnabled =
                                getCount("title_extractor_enabled") != 0;
                            const auto skippedPluginCount = getCount("plugin_skipped_count");
                            const bool hasCapabilities =
                                contentExtractorCount > 0 || entityExtractorCount > 0 ||
                                titleExtractorEnabled || skippedPluginCount > 0;
                            if (hasPlugins || hasEmbeddingInfo || hasCapabilities) {
                                std::cout << "\n" << section_header("Plugins") << "\n\n";
                                std::vector<Row> plugRows;

                                // Plugin providers
                                for (const auto& p : s.providers) {
                                    if (p.isProvider) {
                                        auto sev = p.ready ? Severity::Good : Severity::Warn;
                                        std::string statusText =
                                            p.ready ? "Ready"
                                                    : (p.degraded ? "Degraded" : "Not ready");
                                        std::string extra;
                                        if (p.modelsLoaded > 0) {
                                            extra = std::to_string(p.modelsLoaded) + " models";
                                        }
                                        plugRows.push_back(
                                            {p.name, severity_text(sev, statusText, true), extra});
                                    }
                                }

                                // Embeddings row using AttrBuilder
                                {
                                    auto sev = embedAvail ? Severity::Good : Severity::Warn;
                                    std::string statusText =
                                        embedAvail ? "Available" : "Unavailable";
                                    auto attrs =
                                        AttrBuilder()
                                            .add_if(!s.embeddingBackend.empty(), "backend",
                                                    s.embeddingBackend)
                                            .add_if(!s.embeddingModel.empty(), "model",
                                                    s.embeddingModel)
                                            .add_if(s.embeddingDim > 0, "dim",
                                                    std::to_string(s.embeddingDim))
                                            .add_if(s.embeddingThreadsIntra > 0 ||
                                                        s.embeddingThreadsInter > 0,
                                                    "threads",
                                                    std::to_string(s.embeddingThreadsIntra) + "/" +
                                                        std::to_string(s.embeddingThreadsInter))
                                            .build();
                                    plugRows.push_back({"Embeddings",
                                                        severity_text(sev, statusText, true),
                                                        attrs});
                                }

                                plugRows.push_back(
                                    {"Content Extractors",
                                     severity_text(
                                         contentExtractorCount > 0 ? Severity::Good
                                                                   : Severity::Warn,
                                         contentExtractorCount > 0 ? "Ready" : "Unavailable", true),
                                     std::to_string(contentExtractorCount) + " loaded"});
                                plugRows.push_back(
                                    {"Entity Extractors",
                                     severity_text(
                                         entityExtractorCount > 0 ? Severity::Good : Severity::Warn,
                                         entityExtractorCount > 0 ? "Ready" : "Unavailable", true),
                                     std::to_string(entityExtractorCount) + " loaded"});
                                plugRows.push_back(
                                    {"Title Extractor",
                                     severity_text(
                                         titleExtractorEnabled ? Severity::Good : Severity::Warn,
                                         titleExtractorEnabled ? "Enabled" : "Disabled", true),
                                     titleExtractorEnabled ? "entity-backed title enrichment"
                                                           : "requires entity extractors"});
                                if (skippedPluginCount > 0) {
                                    plugRows.push_back(
                                        {"Plugin Warnings",
                                         severity_text(Severity::Warn, "Skipped during load", true),
                                         std::to_string(skippedPluginCount) + " plugin(s)"});
                                }

                                render_rows(std::cout, plugRows);
                            }

                            // Surface degraded flags prominently when present.
                            auto pluginsDegraded = s.readinessStates.find("plugins_degraded");
                            auto embeddingsDegraded = s.readinessStates.find("embedding_degraded");
                            if ((pluginsDegraded != s.readinessStates.end() &&
                                 pluginsDegraded->second) ||
                                (embeddingsDegraded != s.readinessStates.end() &&
                                 embeddingsDegraded->second)) {
                                std::cout << "\n";
                                std::vector<Row> degraded;
                                if (pluginsDegraded != s.readinessStates.end() &&
                                    pluginsDegraded->second) {
                                    degraded.push_back(
                                        {"⚠ Degraded",
                                         colorize("Plugins may be unavailable", Ansi::YELLOW), ""});
                                }
                                if (embeddingsDegraded != s.readinessStates.end() &&
                                    embeddingsDegraded->second) {
                                    degraded.push_back(
                                        {"⚠ Degraded",
                                         colorize("Embeddings may be unavailable", Ansi::YELLOW),
                                         ""});
                                }
                                render_rows(std::cout, degraded);
                            }

                            if (!s.ready && !waitingSummary.empty()) {
                                std::cout << "\n"
                                          << colorize("⚠ Waiting: " + waitingSummary, Ansi::YELLOW)
                                          << "\n";
                            }
                        }
                        // In verbose mode, pull vector DB quick stats (size + rows) from daemon
                        // stats
                        if (!jsonOutput_ && verbose_) {
                            std::cout << "\n== VERBOSE STATS ==\n";
                            try {
                                auto getU64 = [&](const std::string& key) -> uint64_t {
                                    auto it = s.requestCounts.find(key);
                                    return it != s.requestCounts.end() ? it->second : 0;
                                };

                                // Use shared UI helper for byte formatting
                                using yams::cli::ui::format_bytes;

                                // Post-ingest pipeline
                                {
                                    uint64_t piq = getU64("post_ingest_queued");
                                    uint64_t pii = getU64("post_ingest_inflight");
                                    uint64_t pic = getU64("post_ingest_capacity");
                                    uint64_t pirpcq = getU64("post_ingest_rpc_queued");
                                    uint64_t pirpcc = getU64("post_ingest_rpc_capacity");
                                    uint64_t pirpcb = getU64("post_ingest_rpc_max_per_batch");
                                    uint64_t pil = getU64("post_ingest_latency_ms_ema");
                                    uint64_t pir = getU64("post_ingest_rate_sec_ema");
                                    uint64_t pip = getU64("post_ingest_processed");
                                    uint64_t pif = getU64("post_ingest_failed");
                                    std::cout << "POST : queued=" << piq << ", inflight=" << pii
                                              << ", cap=" << pic << ", rate=" << pir
                                              << "/s, lat=" << pil << "ms"
                                              << ", proc=" << pip << ", fail=" << pif << "\n";
                                    if (pirpcc > 0) {
                                        std::cout << "      rpc: queued=" << pirpcq
                                                  << ", cap=" << pirpcc
                                                  << ", max_per_batch=" << pirpcb << "\n";
                                    }
                                    // Per-stage breakdown with dynamic limits (PBI-05a)
                                    uint64_t ext = getU64("extraction_inflight");
                                    uint64_t extLim = getU64("post_extraction_limit");
                                    uint64_t kgq = getU64("kg_queued");
                                    uint64_t kgc = getU64("kg_consumed");
                                    uint64_t kgi = getU64("kg_inflight");
                                    uint64_t kgLim = getU64("post_kg_limit");
                                    // Entity extraction metrics (external plugins like Ghidra)
                                    uint64_t entq = getU64("entity_queued");
                                    uint64_t entc = getU64("entity_consumed");
                                    uint64_t enti = getU64("entity_inflight");
                                    uint64_t entLim = getU64("post_entity_limit");
                                    // kgq is cumulative queued, kgc is cumulative consumed
                                    // Pending = queued - consumed - inflight (inflight haven't been
                                    // consumed yet)
                                    int64_t kgPending = static_cast<int64_t>(kgq) -
                                                        static_cast<int64_t>(kgc) -
                                                        static_cast<int64_t>(kgi);
                                    if (kgPending < 0)
                                        kgPending = 0;
                                    int64_t entPending = static_cast<int64_t>(entq) -
                                                         static_cast<int64_t>(entc) -
                                                         static_cast<int64_t>(enti);
                                    if (entPending < 0)
                                        entPending = 0;
                                    std::cout << "      stages: extract=" << ext << "/" << extLim
                                              << ", kg(q=" << kgPending << "/i=" << kgi << "/"
                                              << kgLim << ")";
                                    // Only show entity stage if there's any activity
                                    if (entq > 0 || enti > 0) {
                                        std::cout << ", entity(q=" << entPending << "/i=" << enti
                                                  << "/" << entLim << ")";
                                    }
                                    std::cout << "\n";
                                }

                                std::cout << "SEARCH: active=" << searchMetrics.active
                                          << ", queued=" << searchMetrics.queued
                                          << ", executed=" << searchMetrics.executed
                                          << ", cache_hit=" << std::fixed << std::setprecision(1)
                                          << (searchMetrics.cacheHitRate * 100.0)
                                          << "%, lat=" << searchMetrics.avgLatencyUs
                                          << "us, limit=" << searchMetrics.concurrencyLimit << "\n";
                                std::cout.unsetf(std::ios::floatfield);

                                uint64_t casPhys = getU64("cas_physical_bytes");
                                uint64_t total = getU64("physical_total_bytes");

                                if (casPhys > 0 || total > 0) {
                                    uint64_t logical = getU64("storage_logical_bytes");
                                    uint64_t casRaw = getU64("cas_unique_raw_bytes");
                                    if (casRaw == 0)
                                        casRaw = logical;
                                    uint64_t dedupSaved = getU64("cas_dedup_saved_bytes");
                                    uint64_t compSaved = getU64("cas_compress_saved_bytes");
                                    uint64_t meta = getU64("metadata_physical_bytes");
                                    uint64_t idx = getU64("index_physical_bytes");
                                    uint64_t vec = getU64("vector_physical_bytes");
                                    uint64_t tmp = getU64("logs_tmp_physical_bytes");
                                    uint64_t casSaved = dedupSaved + compSaved;

                                    std::cout << "--- Storage Breakdown ---\n";
                                    std::cout << "CAS (Content Store):\n";
                                    std::cout << "  Ingested (logical) : " << format_bytes(casRaw)
                                              << "\n";
                                    std::cout << "  Physical           : " << format_bytes(casPhys)
                                              << "\n";
                                    std::cout << "  Savings            : " << format_bytes(casSaved)
                                              << " (dedup=" << format_bytes(dedupSaved)
                                              << ", compress=" << format_bytes(compSaved) << ")\n";
                                    std::cout << "Overhead:\n";
                                    std::cout << "  Metadata DB        : " << format_bytes(meta)
                                              << "\n";
                                    std::cout << "  Search Index       : " << format_bytes(idx)
                                              << "\n";
                                    std::cout << "  Vector Store       : " << format_bytes(vec)
                                              << "\n";
                                    std::cout << "  Logs & Temp        : " << format_bytes(tmp)
                                              << "\n";
                                    std::cout << "-------------------------\n";
                                    std::cout << "Total Physical Usage : " << format_bytes(total)
                                              << "\n";
                                }

                                bool vecReady = false;
                                auto vectorReady = s.readinessStates.find("vector_index");
                                if (vectorReady != s.readinessStates.end())
                                    vecReady = vectorReady->second;

                                std::string line = "VECDB: ";
                                uint64_t vecBytes = getU64("vector_physical_bytes");
                                if (vecBytes > 0) {
                                    line += "Initialized - " + format_bytes(vecBytes);
                                } else {
                                    line += vecReady ? "Initialized" : "Not initialized";
                                }
                                uint64_t vecRows = getU64("vector_rows");
                                if (vecRows > 0) {
                                    line += " (" + std::to_string(vecRows) + " rows)";
                                }
                                std::cout << line << "\n";

                            } catch (const std::exception& e) {
                                std::cout << "Error fetching verbose stats: " << e.what() << "\n";
                            }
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
                                                std::cout << "\n== CORPUS STATISTICS ==\n";
                                                std::cout << "Documents:        "
                                                          << corpusJson.value("doc_count", 0)
                                                          << "\n";
                                                std::cout
                                                    << "Total Size:       "
                                                    << ui::format_bytes(
                                                           static_cast<uint64_t>(std::max<int64_t>(
                                                               0,
                                                               corpusJson.value("total_size_bytes",
                                                                                int64_t{0}))))
                                                    << "\n";
                                                std::cout
                                                    << "Avg Doc Size:     "
                                                    << ui::format_bytes(static_cast<uint64_t>(
                                                           std::max(0.0, corpusJson.value(
                                                                             "avg_doc_length_bytes",
                                                                             0.0))))
                                                    << "\n\n";

                                                std::cout << "Content Types:\n";
                                                double codeRatio =
                                                    corpusJson.value("code_ratio", 0.0) * 100.0;
                                                double proseRatio =
                                                    corpusJson.value("prose_ratio", 0.0) * 100.0;
                                                double binaryRatio =
                                                    corpusJson.value("binary_ratio", 0.0) * 100.0;
                                                std::cout << "  Code:           " << std::fixed
                                                          << std::setprecision(1) << codeRatio
                                                          << "%\n";
                                                std::cout << "  Prose:          " << proseRatio
                                                          << "%\n";
                                                std::cout << "  Binary:         " << binaryRatio
                                                          << "%\n\n";

                                                std::cout << "Feature Coverage:\n";
                                                double embCov =
                                                    corpusJson.value("embedding_coverage", 0.0) *
                                                    100.0;
                                                double tagCov =
                                                    corpusJson.value("tag_coverage", 0.0) * 100.0;
                                                std::cout << "  Embeddings:     " << embCov << "% ("
                                                          << corpusJson.value("embedding_count", 0)
                                                          << " docs)\n";
                                                std::cout << "  Tags:           " << tagCov << "% ("
                                                          << corpusJson.value("tag_count", 0)
                                                          << " tags)\n";
                                                std::cout << "  KG Symbols:     "
                                                          << corpusJson.value("symbol_count", 0)
                                                          << " (density="
                                                          << corpusJson.value("symbol_density", 0.0)
                                                          << ")\n\n";

                                                std::cout << "Path Structure:\n";
                                                std::cout << "  Avg Depth:      "
                                                          << corpusJson.value("path_depth_avg", 0.0)
                                                          << "\n";
                                                std::cout << "  Max Depth:      "
                                                          << corpusJson.value("path_depth_max", 0.0)
                                                          << "\n\n";

                                                if (corpusJson.contains("classification")) {
                                                    auto cls = corpusJson["classification"];
                                                    std::cout << "Classification:\n";
                                                    if (cls.value("is_code_dominant", false))
                                                        std::cout
                                                            << "  Type:           Code-dominant\n";
                                                    else if (cls.value("is_prose_dominant", false))
                                                        std::cout
                                                            << "  Type:           Prose-dominant\n";
                                                    else if (cls.value("is_mixed", false))
                                                        std::cout << "  Type:           Mixed\n";
                                                    if (cls.value("is_scientific", false))
                                                        std::cout << "  Scientific:     Yes\n";
                                                    if (cls.value("is_minimal", false))
                                                        std::cout << "  Size:           Minimal "
                                                                     "(<100 docs)\n";
                                                    else if (cls.value("is_small", false))
                                                        std::cout << "  Size:           Small (<1K "
                                                                     "docs)\n";
                                                    else if (cls.value("is_large", false))
                                                        std::cout << "  Size:           Large "
                                                                     "(>=10K docs)\n";
                                                    else
                                                        std::cout << "  Size:           Medium\n";
                                                }

                                                if (corpusJson.contains("top_extensions")) {
                                                    std::cout << "\nTop Extensions:\n";
                                                    auto exts = corpusJson["top_extensions"];
                                                    for (auto& [ext, count] : exts.items()) {
                                                        std::cout << "  " << ext << ": " << count
                                                                  << "\n";
                                                    }
                                                }
                                                std::cout.unsetf(std::ios::floatfield);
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
                            std::cout << "\n== CORPUS STATISTICS ==\n";
                            std::cout << "Documents:        " << corpusJson.value("doc_count", 0)
                                      << "\n";
                            std::cout << "Total Size:       "
                                      << ui::format_bytes(static_cast<uint64_t>(std::max<int64_t>(
                                             0, corpusJson.value("total_size_bytes", int64_t{0}))))
                                      << "\n";
                            std::cout << "Avg Doc Size:     "
                                      << ui::format_bytes(static_cast<uint64_t>(std::max(
                                             0.0, corpusJson.value("avg_doc_length_bytes", 0.0))))
                                      << "\n\n";

                            std::cout << "Content Types:\n";
                            double codeRatio = corpusJson.value("code_ratio", 0.0) * 100.0;
                            double proseRatio = corpusJson.value("prose_ratio", 0.0) * 100.0;
                            double binaryRatio = corpusJson.value("binary_ratio", 0.0) * 100.0;
                            std::cout << "  Code:           " << std::fixed << std::setprecision(1)
                                      << codeRatio << "%\n";
                            std::cout << "  Prose:          " << proseRatio << "%\n";
                            std::cout << "  Binary:         " << binaryRatio << "%\n\n";

                            std::cout << "Feature Coverage:\n";
                            double embCov = corpusJson.value("embedding_coverage", 0.0) * 100.0;
                            double tagCov = corpusJson.value("tag_coverage", 0.0) * 100.0;
                            std::cout << "  Embeddings:     " << embCov << "% ("
                                      << corpusJson.value("embedding_count", 0) << " docs)\n";
                            std::cout << "  Tags:           " << tagCov << "% ("
                                      << corpusJson.value("tag_count", 0) << " tags)\n";
                            std::cout << "  KG Symbols:     " << corpusJson.value("symbol_count", 0)
                                      << " (density=" << corpusJson.value("symbol_density", 0.0)
                                      << ")\n\n";

                            std::cout << "Path Structure:\n";
                            std::cout
                                << "  Avg Depth:      " << corpusJson.value("path_depth_avg", 0.0)
                                << "\n";
                            std::cout
                                << "  Max Depth:      " << corpusJson.value("path_depth_max", 0.0)
                                << "\n\n";

                            if (corpusJson.contains("classification")) {
                                auto cls = corpusJson["classification"];
                                std::cout << "Classification:\n";
                                if (cls.value("is_code_dominant", false))
                                    std::cout << "  Type:           Code-dominant\n";
                                else if (cls.value("is_prose_dominant", false))
                                    std::cout << "  Type:           Prose-dominant\n";
                                else if (cls.value("is_mixed", false))
                                    std::cout << "  Type:           Mixed\n";
                                if (cls.value("is_scientific", false))
                                    std::cout << "  Scientific:     Yes\n";
                                if (cls.value("is_minimal", false))
                                    std::cout << "  Size:           Minimal (<100 docs)\n";
                                else if (cls.value("is_small", false))
                                    std::cout << "  Size:           Small (<1K docs)\n";
                                else if (cls.value("is_large", false))
                                    std::cout << "  Size:           Large (>=10K docs)\n";
                                else
                                    std::cout << "  Size:           Medium\n";
                            }

                            if (corpusJson.contains("top_extensions")) {
                                std::cout << "\nTop Extensions:\n";
                                auto exts = corpusJson["top_extensions"];
                                for (auto& [ext, count] : exts.items()) {
                                    std::cout << "  " << ext << ": " << count << "\n";
                                }
                            }
                            std::cout.unsetf(std::ios::floatfield);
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
