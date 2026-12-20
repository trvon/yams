// SPDX-License-Identifier: GPL-3.0-or-later
#include "status_command_render.h"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <exception>
#include <iomanip>
#include <ostream>
#include <sstream>
#include <string>
#include <vector>

#include <nlohmann/json.hpp>

#include <yams/cli/daemon_status_render.h>
#include <yams/cli/p2p_pair_ux.h>
#include <yams/cli/status_metrics.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/daemon/ipc/ipc_protocol.h>

namespace yams::cli {

void renderProbeStatus(const yams::daemon::StatusResponse& s, std::string_view reportedDataDir,
                       bool jsonOutput, std::ostream& out) {
    const std::string lifecycle = s.overallStatus.empty()
                                      ? (s.ready ? "ready" : (s.running ? "starting" : "stopped"))
                                      : s.overallStatus;
    if (jsonOutput) {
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
            j["dataDir"] = std::string(reportedDataDir);
        }
        out << j.dump() << std::endl;
    } else {
        out << "daemon=" << lifecycle << " ready=" << (s.ready ? "true" : "false")
            << " uptime=" << s.uptimeSeconds << "s"
            << " conn=" << s.activeConnections << std::endl;
    }
}

void renderDaemonStatusJson(const yams::daemon::StatusResponse& s,
                            const SyncStatusSummary& syncSummary, std::string_view reportedDataDir,
                            std::ostream& out) {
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
    (void)snapshotAgeMs;
    (void)snapshotStale;
    (void)detailAgeMs;
    (void)detailStale;
    (void)detailAvailable;
    (void)searchMetrics;
    nlohmann::json j;
    j["running"] = s.running;
    j["ready"] = s.ready;
    j["lifecycle_state"] = s.overallStatus.empty()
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
        if (walTx > 0 || walPending > 0 || walTotal > 0 || walBytes > 0 || walLogs > 0) {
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
        const char* levelNames[] = {"normal", "warning", "critical", "emergency"};
        uint8_t lvl = std::min(s.governorPressureLevel, static_cast<uint8_t>(3));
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
        caps["content_extractors_loaded"] = getCount("content_extractors_loaded");
        caps["entity_extractors_loaded"] = getCount("entity_extractors_loaded");
        caps["title_extractor_enabled"] = getCount("title_extractor_enabled") != 0;
        caps["plugin_skipped_count"] = getCount("plugin_skipped_count");
        // The *_ready fields are kept for existing scripts; they say
        // whether each extractor kind is loaded.
        caps["content_extractors_ready"] = getCount("content_extractors_loaded") > 0;
        caps["entity_extractors_ready"] = getCount("entity_extractors_loaded") > 0;
        caps["title_extractor_ready"] = getCount("title_extractor_enabled") != 0;
        caps["plugin_warnings_present"] = getCount("plugin_skipped_count") > 0;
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
        uint64_t spaceSaved = (logical > physical) ? (logical - physical) : 0ULL;
        double spaceSavedPct =
            static_cast<double>(spaceSaved) * 100.0 / static_cast<double>(logical);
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
    diskJson["minimum_write_admission_bytes"] = disk.minimumWriteAdmissionBytes;
    diskJson["emergency_reserve_bytes"] = disk.emergencyReserveBytes;
    j["storage"] = std::move(diskJson);

    // Embedding runtime telemetry (daemon)
    {
        const auto dimMismatch = detectVectorDimMismatch(s.vectorDbDim, s.embeddingDim);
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
            rpc["max_per_batch"] = getCount("post_ingest_rpc_max_per_batch");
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
            stages["backpressure_rejects"] = getCount("post_ingest_backpressure_rejects");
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
    out << j.dump(2) << std::endl;
}

void renderDaemonStatusText(const yams::daemon::StatusResponse& s,
                            const SyncStatusSummary& syncSummary, std::string_view reportedDataDir,
                            bool verbose, std::ostream& out) {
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
    std::string waitingSummary;
    (void)snapshotAgeMs;
    (void)snapshotStale;
    (void)detailAgeMs;
    (void)detailStale;
    (void)detailAvailable;
    using namespace yams::cli::ui;
    out << title_banner("DAEMON STATUS") << "\n\n";

    std::vector<Row> overview;
    // State with indicator
    std::string stateStr = s.overallStatus.empty() ? (s.ready     ? "Ready"
                                                      : s.running ? "Starting"
                                                                  : "Stopped")
                                                   : s.overallStatus;
    bool stateOk = (stateStr == "Ready" || stateStr == "ready");
    std::string stateIcon = stateOk ? "✓ " : "⚠ ";
    overview.push_back(
        {"State", colorize(stateIcon + stateStr, stateOk ? Ansi::GREEN : Ansi::YELLOW), ""});
    overview.push_back({"Version", s.version, ""});
    overview.push_back({"Uptime", format_duration(s.uptimeSeconds), ""});
    std::ostringstream connInfo;
    connInfo << s.activeConnections << "/" << s.maxConnections << " active";
    if (s.connectionSlotsFree > 0)
        connInfo << ", " << s.connectionSlotsFree << " free";
    if (s.oldestConnectionAge > 0)
        connInfo << ", oldest " << s.oldestConnectionAge << "s";
    overview.push_back({"Connections", connInfo.str(), ""});
    overview.push_back({"Requests", std::to_string(s.requestsProcessed), ""});
    if (s.retryAfterMs > 0) {
        overview.push_back({"Backpressure",
                            colorize(std::to_string(s.retryAfterMs) + "ms cooldown", Ansi::YELLOW),
                            ""});
    }
    out << section_header("Overview") << "\n\n";
    render_rows(out, overview);
    // Paths are useful only in full, so this line is never truncated.
    if (!reportedDataDir.empty())
        out << "  Data dir     " << reportedDataDir << "\n";
    out << "  Sync: " << syncSummary.oneLine << "\n";

    // Resources with progress bars
    out << "\n" << section_header("Resources") << "\n\n";
    std::vector<Row> resources;
    std::ostringstream cpuVal;
    cpuVal << std::fixed << std::setprecision(1) << s.cpuUsagePercent << "%";
    resources.push_back({"CPU", cpuVal.str(), ""});
    resources.push_back({"Memory", std::to_string((int)s.memoryUsageMb) + " MB", ""});
    {
        const uint64_t footprintBytes = getCount("status_mem_phys_footprint_bytes");
        const uint64_t rssBytes = getCount("status_mem_rss_bytes");
        const uint64_t mallocBytes = getCount("status_mem_malloc_allocated_bytes");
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
            memDetail << label << "=" << (bytes / (1024ULL * 1024ULL)) << " MB";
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
        const uint64_t allocUs = getCount("status_diag_allocator_sample_us");
        const uint64_t logBytes = getCount("status_diag_msl_stack_log_bytes");
        const uint64_t logFiles = getCount("status_diag_msl_stack_log_files");
        uint64_t logWarnBytes = getCount("status_diag_msl_stack_log_warn_bytes");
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
                append("stack_logs=" + std::to_string(logBytes / (1024ULL * 1024ULL)) + " MB/" +
                       std::to_string(logFiles) + " files");
            }
            const bool logPressure = logBytes >= logWarnBytes && logWarnBytes > 0;
            resources.push_back(
                {"Memory Diagnostics",
                 severity_text(logPressure ? Severity::Warn : Severity::Good, diag.str(), true),
                 logPressure ? "restart after profiling; use memory profile" : ""});
        }
    }
    resources.push_back(
        {"Pools", "ipc=" + std::to_string(s.ipcPoolSize) + " io=" + std::to_string(s.ioPoolSize),
         ""});
    // Worker pool with progress bar
    uint64_t threads = getCount("worker_threads");
    uint64_t active = getCount("worker_active");
    uint64_t queued = getCount("worker_queued");
    if (threads > 0) {
        double workerFrac = static_cast<double>(active) / static_cast<double>(threads);
        std::string workerBar = progress_with_stats(workerFrac, 10, {{active, threads}}, "active");
        if (queued > 0)
            workerBar += " · " + std::to_string(queued) + " queued";
        resources.push_back({"Workers", workerBar, ""});
    }
    render_rows(out, resources);

    // Search metrics
    out << "\n" << section_header("Search") << "\n\n";
    std::vector<Row> searchRows;
    std::ostringstream searchVal;
    searchVal << searchMetrics.active << " active · " << searchMetrics.queued << " queued";
    searchRows.push_back({"Queries", searchVal.str(), ""});
    std::ostringstream searchPerf;
    searchPerf << std::fixed << std::setprecision(1) << (searchMetrics.cacheHitRate * 100.0)
               << "% cache · " << searchMetrics.avgLatencyUs << "µs latency";
    searchRows.push_back({"Performance", searchPerf.str(), ""});
    if (searchMetrics.concurrencyLimit > 0) {
        searchRows.push_back({"Concurrency", std::to_string(searchMetrics.concurrencyLimit), ""});
    }
    // Search tuning state (corpus-aware FSM)
    if (!s.searchTuningState.empty()) {
        std::ostringstream tuneVal;
        tuneVal << s.searchTuningState;
        if (!s.searchTuningReason.empty())
            tuneVal << " (" << s.searchTuningReason << ")";
        searchRows.push_back({"Tuning", tuneVal.str(), ""});
    }
    std::string maintenance = s.searchAutomaticRebuildsEnabled ? "automatic rebuilds enabled"
                                                               : "automatic rebuilds disabled";
    if (!s.searchAutomaticRebuildsSource.empty()) {
        maintenance += " (" + s.searchAutomaticRebuildsSource + ")";
    }
    searchRows.push_back({"Maintenance", std::move(maintenance), ""});
    render_rows(out, searchRows);

    if (!s.runtimeTuning.empty()) {
        out << "\n" << section_header("Runtime Tuning") << "\n\n";
        std::vector<Row> tuningRows;
        for (const auto& [key, value] : s.runtimeTuning) {
            if (key.ends_with(".source")) {
                continue;
            }
            const auto source = s.runtimeTuning.find(key + ".source");
            tuningRows.push_back(
                {key, value, source == s.runtimeTuning.end() ? std::string{} : source->second});
        }
        render_rows(out, tuningRows);
    }

    // Resource Governor with progress bar
    if (s.governorBudgetBytes > 0) {
        out << "\n" << section_header("Resource Governor") << "\n\n";
        std::vector<Row> governor;
        const char* levelNames[] = {"Normal", "Warning", "Critical", "Emergency"};
        uint8_t lvl = std::min(s.governorPressureLevel, static_cast<uint8_t>(3));
        double memFrac =
            static_cast<double>(s.governorRssBytes) / static_cast<double>(s.governorBudgetBytes);
        uint64_t memMb = s.governorRssBytes / (1024ULL * 1024);
        uint64_t budgetMb = s.governorBudgetBytes / (1024ULL * 1024);
        std::string memBar = progress_with_stats(memFrac, 10, {{memMb, budgetMb}}, "MB");
        std::string indicator = (lvl == 0) ? " ✓" : (lvl == 1) ? " ⚠" : " ✗";
        governor.push_back({"Memory", memBar + indicator + " " + levelNames[lvl], ""});
        governor.push_back({"Headroom", std::to_string(s.governorHeadroomPct) + "%", ""});
        if (s.onnxTotalSlots > 0) {
            double onnxFrac =
                static_cast<double>(s.onnxUsedSlots) / static_cast<double>(s.onnxTotalSlots);
            std::string onnxBar =
                progress_with_stats(onnxFrac, 8, {{s.onnxUsedSlots, s.onnxTotalSlots}}, "slots");
            governor.push_back({"ONNX", onnxBar, ""});
        }
        render_rows(out, governor);
    }
    // Storage & Embeddings section
    out << "\n" << section_header("Storage & Embeddings") << "\n\n";
    std::vector<Row> storageRows;
    try {
        uint64_t docs = 0, logical = 0, physical = 0, indexed = 0, embedded = 0, vectorCount = 0;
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
            diskValue << " · " << format_bytes(*disk.availableBytes) << " free";
        }
        if (disk.capacityBytes) {
            diskValue << " / " << format_bytes(*disk.capacityBytes);
        }
        storageRows.push_back({"Disk", diskValue.str(), ""});

        // Embedding coverage progress bar (doc-level)
        if (docs > 0 && embedded > 0) {
            double embFrac = static_cast<double>(embedded) / static_cast<double>(docs);
            std::string embBar = progress_with_stats(embFrac, 10, {{embedded, docs}});
            storageRows.push_back({"Embeddings", embBar, ""});
        }

        if (vectorCount > 0) {
            storageRows.push_back({"Vectors", std::to_string(vectorCount) + " rows", ""});
        }

        const auto dimMismatch = detectVectorDimMismatch(s.vectorDbDim, s.embeddingDim);
        if (dimMismatch.mismatch) {
            const auto vdb = formatVectorDbStatus(s.vectorDbReady, s.vectorDbInitAttempted, false,
                                                  s.vectorDbDim, s.embeddingDim);
            storageRows.push_back({"Vector DB", severity_text(Severity::Warn, vdb.text, true), ""});
        }
    } catch (...) {
        storageRows.push_back({"Storage", "Error reading stats", ""});
    }
    render_rows(out, storageRows);
    if (const auto dimMismatch = detectVectorDimMismatch(s.vectorDbDim, s.embeddingDim);
        dimMismatch.mismatch) {
        out << "\n"
            << colorize("• Vector dim mismatch: " +
                            formatVectorDimMismatchHint(dimMismatch.modelDim),
                        Ansi::YELLOW)
            << "\n";
    }

    // Post-ingest pipeline summary (show when there's activity)
    uint64_t piq = getCount("post_ingest_queued");
    uint64_t pii = getCount("post_ingest_inflight");
    uint64_t piCap = getCount("post_ingest_capacity");
    uint64_t deferredDepth = getCount("deferred_queue_depth");
    if (piq > 0 || pii > 0 || deferredDepth > 0) {
        out << "\n" << section_header("Post-Ingest Pipeline") << "\n\n";
        std::vector<Row> postRows;
        double qFrac = piCap > 0 ? static_cast<double>(piq) / static_cast<double>(piCap) : 0.0;
        std::string qBar = progress_with_stats(qFrac, 10, {{piq, piCap}});
        postRows.push_back({"Queue", qBar, ""});
        if (pii > 0)
            postRows.push_back({"Inflight", std::to_string(pii) + " active", ""});
        if (deferredDepth > 0)
            postRows.push_back({"Deferred", std::to_string(deferredDepth) + " pending adds", ""});
        render_rows(out, postRows);
    }

    // Embedding runtime summary (prefer readiness when daemon omits fields)
    bool embedAvail = s.embeddingAvailable;
    auto embeddingReady = s.readinessStates.find("vector_embeddings_available");
    if (embeddingReady != s.readinessStates.end())
        embedAvail = embeddingReady->second;

    // Plugins & Embeddings section
    bool hasPlugins = !s.providers.empty();
    bool hasEmbeddingInfo =
        !s.embeddingBackend.empty() || !s.embeddingModel.empty() || s.embeddingDim > 0;
    const auto contentExtractorCount = getCount("content_extractors_loaded");
    const auto entityExtractorCount = getCount("entity_extractors_loaded");
    const bool titleExtractorEnabled = getCount("title_extractor_enabled") != 0;
    const auto skippedPluginCount = getCount("plugin_skipped_count");
    const bool hasCapabilities = contentExtractorCount > 0 || entityExtractorCount > 0 ||
                                 titleExtractorEnabled || skippedPluginCount > 0;
    if (hasPlugins || hasEmbeddingInfo || hasCapabilities) {
        out << "\n" << section_header("Plugins") << "\n\n";
        std::vector<Row> plugRows;

        // Plugin providers
        for (const auto& p : s.providers) {
            if (p.isProvider) {
                auto sev = p.ready ? Severity::Good : Severity::Warn;
                std::string statusText =
                    p.ready ? "Ready" : (p.degraded ? "Degraded" : "Not ready");
                std::string extra;
                if (p.modelsLoaded > 0) {
                    extra = std::to_string(p.modelsLoaded) + " models";
                }
                plugRows.push_back({p.name, severity_text(sev, statusText, true), extra});
            }
        }

        // Embeddings row using AttrBuilder
        {
            auto sev = embedAvail ? Severity::Good : Severity::Warn;
            std::string statusText = embedAvail ? "Available" : "Unavailable";
            auto attrs =
                AttrBuilder()
                    .add_if(!s.embeddingBackend.empty(), "backend", s.embeddingBackend)
                    .add_if(!s.embeddingModel.empty(), "model", s.embeddingModel)
                    .add_if(s.embeddingDim > 0, "dim", std::to_string(s.embeddingDim))
                    .add_if(s.embeddingThreadsIntra > 0 || s.embeddingThreadsInter > 0, "threads",
                            std::to_string(s.embeddingThreadsIntra) + "/" +
                                std::to_string(s.embeddingThreadsInter))
                    .build();
            plugRows.push_back({"Embeddings", severity_text(sev, statusText, true), attrs});
        }

        plugRows.push_back(
            {"Content Extractors",
             severity_text(contentExtractorCount > 0 ? Severity::Good : Severity::Warn,
                           contentExtractorCount > 0 ? "Ready" : "Unavailable", true),
             std::to_string(contentExtractorCount) + " loaded"});
        plugRows.push_back(
            {"Entity Extractors",
             severity_text(entityExtractorCount > 0 ? Severity::Good : Severity::Warn,
                           entityExtractorCount > 0 ? "Ready" : "Unavailable", true),
             std::to_string(entityExtractorCount) + " loaded"});
        plugRows.push_back({"Title Extractor",
                            severity_text(titleExtractorEnabled ? Severity::Good : Severity::Warn,
                                          titleExtractorEnabled ? "Enabled" : "Disabled", true),
                            titleExtractorEnabled ? "entity-backed title enrichment"
                                                  : "requires entity extractors"});
        if (skippedPluginCount > 0) {
            plugRows.push_back({"Plugin Warnings",
                                severity_text(Severity::Warn, "Skipped during load", true),
                                std::to_string(skippedPluginCount) + " plugin(s)"});
        }

        render_rows(out, plugRows);
    }

    // Surface degraded flags prominently when present.
    auto pluginsDegraded = s.readinessStates.find("plugins_degraded");
    auto embeddingsDegraded = s.readinessStates.find("embedding_degraded");
    if ((pluginsDegraded != s.readinessStates.end() && pluginsDegraded->second) ||
        (embeddingsDegraded != s.readinessStates.end() && embeddingsDegraded->second)) {
        out << "\n";
        std::vector<Row> degraded;
        if (pluginsDegraded != s.readinessStates.end() && pluginsDegraded->second) {
            degraded.push_back(
                {"⚠ Degraded", colorize("Plugins may be unavailable", Ansi::YELLOW), ""});
        }
        if (embeddingsDegraded != s.readinessStates.end() && embeddingsDegraded->second) {
            degraded.push_back(
                {"⚠ Degraded", colorize("Embeddings may be unavailable", Ansi::YELLOW), ""});
        }
        render_rows(out, degraded);
    }

    if (!s.ready && !waitingSummary.empty()) {
        out << "\n" << colorize("⚠ Waiting: " + waitingSummary, Ansi::YELLOW) << "\n";
    }

    if (verbose) {
        out << "\n== VERBOSE STATS ==\n";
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
                out << "POST : queued=" << piq << ", inflight=" << pii << ", cap=" << pic
                    << ", rate=" << pir << "/s, lat=" << pil << "ms"
                    << ", proc=" << pip << ", fail=" << pif << "\n";
                if (pirpcc > 0) {
                    out << "      rpc: queued=" << pirpcq << ", cap=" << pirpcc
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
                int64_t kgPending = static_cast<int64_t>(kgq) - static_cast<int64_t>(kgc) -
                                    static_cast<int64_t>(kgi);
                if (kgPending < 0)
                    kgPending = 0;
                int64_t entPending = static_cast<int64_t>(entq) - static_cast<int64_t>(entc) -
                                     static_cast<int64_t>(enti);
                if (entPending < 0)
                    entPending = 0;
                out << "      stages: extract=" << ext << "/" << extLim << ", kg(q=" << kgPending
                    << "/i=" << kgi << "/" << kgLim << ")";
                // Only show entity stage if there's any activity
                if (entq > 0 || enti > 0) {
                    out << ", entity(q=" << entPending << "/i=" << enti << "/" << entLim << ")";
                }
                out << "\n";
            }

            out << "SEARCH: active=" << searchMetrics.active << ", queued=" << searchMetrics.queued
                << ", executed=" << searchMetrics.executed << ", cache_hit=" << std::fixed
                << std::setprecision(1) << (searchMetrics.cacheHitRate * 100.0)
                << "%, lat=" << searchMetrics.avgLatencyUs
                << "us, limit=" << searchMetrics.concurrencyLimit << "\n";
            out.unsetf(std::ios::floatfield);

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

                out << "--- Storage Breakdown ---\n";
                out << "CAS (Content Store):\n";
                out << "  Ingested (logical) : " << format_bytes(casRaw) << "\n";
                out << "  Physical           : " << format_bytes(casPhys) << "\n";
                out << "  Savings            : " << format_bytes(casSaved)
                    << " (dedup=" << format_bytes(dedupSaved)
                    << ", compress=" << format_bytes(compSaved) << ")\n";
                out << "Overhead:\n";
                out << "  Metadata DB        : " << format_bytes(meta) << "\n";
                out << "  Search Index       : " << format_bytes(idx) << "\n";
                out << "  Vector Store       : " << format_bytes(vec) << "\n";
                out << "  Logs & Temp        : " << format_bytes(tmp) << "\n";
                out << "-------------------------\n";
                out << "Total Physical Usage : " << format_bytes(total) << "\n";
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
            out << line << "\n";

        } catch (const std::exception& e) {
            out << "Error fetching verbose stats: " << e.what() << "\n";
        }
    }
}

void renderCorpusStatsText(const nlohmann::json& corpusJson, std::ostream& out) {
    out << "\n== CORPUS STATISTICS ==\n";
    out << "Documents:        " << corpusJson.value("doc_count", 0) << "\n";
    out << "Total Size:       "
        << ui::format_bytes(static_cast<uint64_t>(
               std::max<int64_t>(0, corpusJson.value("total_size_bytes", int64_t{0}))))
        << "\n";
    out << "Avg Doc Size:     "
        << ui::format_bytes(
               static_cast<uint64_t>(std::max(0.0, corpusJson.value("avg_doc_length_bytes", 0.0))))
        << "\n\n";

    out << "Content Types:\n";
    double codeRatio = corpusJson.value("code_ratio", 0.0) * 100.0;
    double proseRatio = corpusJson.value("prose_ratio", 0.0) * 100.0;
    double binaryRatio = corpusJson.value("binary_ratio", 0.0) * 100.0;
    out << "  Code:           " << std::fixed << std::setprecision(1) << codeRatio << "%\n";
    out << "  Prose:          " << proseRatio << "%\n";
    out << "  Binary:         " << binaryRatio << "%\n\n";

    out << "Feature Coverage:\n";
    double embCov = corpusJson.value("embedding_coverage", 0.0) * 100.0;
    double tagCov = corpusJson.value("tag_coverage", 0.0) * 100.0;
    out << "  Embeddings:     " << embCov << "% (" << corpusJson.value("embedding_count", 0)
        << " docs)\n";
    out << "  Tags:           " << tagCov << "% (" << corpusJson.value("tag_count", 0)
        << " tags)\n";
    out << "  KG Symbols:     " << corpusJson.value("symbol_count", 0)
        << " (density=" << corpusJson.value("symbol_density", 0.0) << ")\n\n";

    out << "Path Structure:\n";
    out << "  Avg Depth:      " << corpusJson.value("path_depth_avg", 0.0) << "\n";
    out << "  Max Depth:      " << corpusJson.value("path_depth_max", 0.0) << "\n\n";

    if (corpusJson.contains("classification")) {
        auto cls = corpusJson["classification"];
        out << "Classification:\n";
        if (cls.value("is_code_dominant", false))
            out << "  Type:           Code-dominant\n";
        else if (cls.value("is_prose_dominant", false))
            out << "  Type:           Prose-dominant\n";
        else if (cls.value("is_mixed", false))
            out << "  Type:           Mixed\n";
        if (cls.value("is_scientific", false))
            out << "  Scientific:     Yes\n";
        if (cls.value("is_minimal", false))
            out << "  Size:           Minimal (<100 docs)\n";
        else if (cls.value("is_small", false))
            out << "  Size:           Small (<1K docs)\n";
        else if (cls.value("is_large", false))
            out << "  Size:           Large (>=10K docs)\n";
        else
            out << "  Size:           Medium\n";
    }

    if (corpusJson.contains("top_extensions")) {
        out << "\nTop Extensions:\n";
        auto exts = corpusJson["top_extensions"];
        for (auto& [ext, count] : exts.items()) {
            out << "  " << ext << ": " << count << "\n";
        }
    }
    out.unsetf(std::ios::floatfield);
}

} // namespace yams::cli
