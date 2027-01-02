/// @file repair_command.cpp
/// @brief Thin RPC client for `yams repair` — delegates all work to the daemon's RepairService.

#include <spdlog/spdlog.h>
#include <atomic>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <optional>
#include <string_view>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>

#include <yams/cli/command.h>
#include <yams/cli/daemon_helpers.h>
#include <yams/cli/status_metrics.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/yams_cli.h>
#include <yams/config/config_helpers.h>
#include <yams/core/types.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/ipc/ipc_protocol.h>

namespace yams::cli {

namespace {

// Outside foreground mode the daemon only queues embedding work, and says so in the message.
bool onlyQueued(std::string_view operation, std::string_view message) {
    return operation == "embeddings" && message.starts_with("Queued ");
}

} // namespace

class RepairCommand : public ICommand {
public:
    std::string getName() const override { return "repair"; }

    std::string getDescription() const override { return "Repair and maintain storage integrity"; }

    void registerCommand(CLI::App& app, YamsCLI* cli) override {
        cli_ = cli;

        auto* cmd = app.add_subcommand("repair", getDescription());

        cmd->add_flag("--orphans", repairOrphans_, "Clean orphaned metadata entries");
        cmd->add_flag("--mime", repairMime_, "Repair missing MIME types");
        cmd->add_flag("--chunks", repairChunks_, "Clean orphaned chunk files");
        cmd->add_flag("--embeddings", repairEmbeddings_, "Generate missing vector embeddings");
        cmd->add_flag("--fts5", repairFts5_, "Rebuild FTS5 index for documents (best-effort)");
        cmd->add_flag("--optimize", optimizeDb_,
                      "Run safe database optimization (checkpoint + PRAGMA optimize)");
        cmd->add_flag("--downloads", repairDownloads_,
                      "Repair download documents: add tags/metadata and normalize names");
        cmd->add_flag("--path-tree", repairPathTree_,
                      "Rebuild path tree index for documents missing from the tree");
        cmd->add_flag("--refs,--ref", repairBlockRefs_,
                      "Repair block_references with correct sizes from CAS files");
        cmd->add_flag("--stuck", repairStuckDocs_,
                      "Recover stuck documents (failed extraction, ghost success, stalled)");
        cmd->add_flag("--graph", repairGraph_,
                      "Rebuild knowledge graph nodes/edges and clean orphaned KG entries");
        cmd->add_flag("--topology", repairTopology_,
                      "Rebuild topology cluster artifacts from semantic graph and embeddings");
        cmd->add_flag(
            "--p2p", repairP2p_,
            "Check or repair direct P2P watermark/epoch divergence (archives op-store and "
            "advances corpus_epoch; pair peers again afterwards)");
        cmd->add_flag("--dedupe", repairDedupe_,
                      "Remove semantic duplicates using persisted doctor suggestions");
        cmd->add_option("--include-mime", includeMime_,
                        "Additional MIME types to embed (e.g., application/pdf). Repeatable.")
            ->type_size(-1);
        cmd->add_option("--model", embeddingModel_, "Embedding model to use (overrides preferred)");
        cmd->add_flag("--all", repairAll_, "Run all repair operations");
        cmd->add_flag("--dry-run", dryRun_, "Preview changes without applying");
        cmd->add_flag("--foreground", foreground_,
                      "Run embeddings repair in the foreground (stream progress)");
        cmd->add_flag("-v,--verbose", verbose_, "Show detailed progress and transient errors");
        cmd->add_flag(
            "--force", force_,
            "Force full rebuild (skip incremental optimizations and confirmation prompts)");
        cmd->add_flag("--remove-corrupt", removeCorrupt_,
                      "Remove corrupt DB files after successful salvage");
        cmd->add_option("--max-retries", maxRetries_, "Max retry attempts for stuck documents");

        cmd->callback([this]() {
            auto result = execute();
            if (!result) {
                std::string msg = result.error().message;
                auto addHint = [&](std::string_view h) {
                    if (msg.find("hint:") == std::string::npos &&
                        msg.find(h) == std::string::npos) {
                        msg += std::string(" (") + std::string(h) + ")";
                    }
                };
                if (msg.find("FTS5") != std::string::npos ||
                    msg.find("tokenize") != std::string::npos) {
                    addHint("hint: run 'yams repair --fts5'");
                } else if (msg.find("daemon") != std::string::npos ||
                           msg.find("connect") != std::string::npos) {
                    addHint("hint: start the daemon first with 'yams daemon start'");
                }
                spdlog::error("Repair failed: {}", msg);
                // NOLINTNEXTLINE(concurrency-mt-unsafe): CLI exit path
                std::exit(1);
            }
        });
    }

    yams::daemon::RepairRequest buildRequest() const {
        using namespace yams::daemon;

        bool repairOrphans = repairOrphans_;
        // If no specific repair requested, default to orphans
        if (!repairOrphans && !repairMime_ && !repairChunks_ && !repairEmbeddings_ &&
            !repairFts5_ && !optimizeDb_ && !repairDownloads_ && !repairPathTree_ &&
            !repairBlockRefs_ && !repairStuckDocs_ && !repairGraph_ && !repairTopology_ &&
            !repairP2p_ && !repairDedupe_ && !repairAll_) {
            repairOrphans = true;
        }

        // Build the RPC request
        // NOTE: --all includes --optimize (checkpoint + PRAGMA optimize + refs maintenance)
        // while intentionally keeping --refs and --topology explicit because they can be
        // slow or disruptive on large live stores.
        const bool effectiveAll = repairAll_;
        RepairRequest req;
        req.repairOrphans = repairOrphans || effectiveAll;
        req.repairMime = repairMime_ || effectiveAll;
        req.repairDownloads = repairDownloads_ || effectiveAll;
        req.repairPathTree = repairPathTree_ || effectiveAll;
        req.repairChunks = repairChunks_ || effectiveAll;
        req.repairBlockRefs = repairBlockRefs_;
        req.repairFts5 = repairFts5_ || effectiveAll;
        req.repairEmbeddings = repairEmbeddings_ || effectiveAll;
        req.repairStuckDocs = repairStuckDocs_ || effectiveAll;
        req.repairGraph = repairGraph_ || effectiveAll;
        req.repairTopology = repairTopology_;
        req.repairP2p = repairP2p_;
        req.repairDedupe = repairDedupe_ || effectiveAll;
        req.optimizeDb = optimizeDb_ || effectiveAll;
        req.repairAll = false;
        req.dryRun = dryRun_;
        req.verbose = verbose_;
        req.force = force_;
        req.removeCorrupt = removeCorrupt_;
        req.foreground = foreground_;
        req.embeddingModel = embeddingModel_;
        req.includeMime = includeMime_;
        req.maxRetries = maxRetries_;
        return req;
    }

    Result<void> execute() override {
        using namespace yams::daemon;

        RepairRequest req = buildRequest();

        // Banner
        std::cout << ui::title_banner("YAMS Storage Repair") << "\n\n";
        try {
            auto dd = cli_->getDataPath();
            std::cout << "  " << ui::key_value("Data directory", dd.string()) << "\n\n";
        } catch (...) { // NOLINT(bugprone-empty-catch)
            // Intentional best-effort path; keep the primary operation unaffected.
        }

        if (dryRun_) {
            std::cout << ui::status_info("[DRY RUN MODE] No changes will be made") << "\n\n";
        }

        // Connect to daemon
        ClientConfig cfg;
        cfg.executor = getExecutor();
        if (cli_->hasExplicitDataDir()) {
            cfg.dataDir = cli_->getDataPath();
        }
        // Repair can take a long time — generous timeout
        cfg.requestTimeout = std::chrono::milliseconds(600000);
        cfg.headerTimeout = std::chrono::milliseconds(600000);
        cfg.bodyTimeout = std::chrono::milliseconds(600000);

        auto leaseRes = acquire_cli_daemon_client_shared_with_fallback(
            cfg, CliDaemonAccessPolicy::AllowInProcessFallback);
        if (!leaseRes) {
            return Error{ErrorCode::NetworkError,
                         "Cannot connect to daemon: " + leaseRes.error().message +
                             " (is the daemon running?)"};
        }
        auto leaseHandle = std::move(leaseRes.value());

        // Pre-flight: if the daemon is already running a repair (on-demand or auto-repair
        // fast/warm/cold tier), fail fast with a clear message instead of sitting on a
        // silently-queued RPC that may not emit progress for minutes.
        if (auto repairState = probeDaemonRepairState(**leaseHandle); repairState) {
            const auto& state = repairState.value();
            if (state.inProgress) {
                std::cout << "\n"
                          << ui::status_info(
                                 "A repair operation is already running. "
                                 "Please wait for it to finish before starting another.")
                          << "\n";
                return Result<void>();
            }
        } else {
            spdlog::debug("repair pre-flight status probe failed: {}", repairState.error().message);
        }

        // State for rendering progress
        const auto startTime = std::chrono::steady_clock::now();
        auto nowMillis = [] {
            return std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::steady_clock::now().time_since_epoch())
                .count();
        };

        // Heap-allocated progress state shared with the detached RPC coroutine so timeout
        // never leaves dangling stack references.
        struct ProgressState {
            std::mutex mutex;
            std::string lastOperation;
            std::string lastObservedOperation;
            std::string lastPhase;
            std::string lastMessage;
            uint64_t lastProcessed = 0;
            uint64_t lastTotal = 0;
            ui::LiveLine liveLine;
            std::atomic<long long> lastProgressAtMs{0};
            std::atomic<bool> timedOut{false};
        };
        auto progressState = std::make_shared<ProgressState>();
        progressState->lastProgressAtMs.store(nowMillis(), std::memory_order_relaxed);

        // Streaming event callback — renders progress to stdout
        auto onEvent = [progressState, nowMillis](const RepairEvent& ev) {
            progressState->lastProgressAtMs.store(nowMillis(), std::memory_order_relaxed);
            std::lock_guard<std::mutex> lock(progressState->mutex);
            if (progressState->timedOut.load(std::memory_order_acquire)) {
                return;
            }
            if (!ev.operation.empty())
                progressState->lastObservedOperation = ev.operation;
            progressState->lastPhase = ev.phase;
            progressState->lastMessage = ev.message;
            progressState->lastProcessed = ev.processed;
            if (ev.total > 0)
                progressState->lastTotal = ev.total;

            // Print section transitions
            if (ev.operation != progressState->lastOperation) {
                if (!progressState->lastOperation.empty()) {
                    progressState->liveLine.finish();
                    std::cout << "\n";
                }
                progressState->lastOperation = ev.operation;
                std::cout << "  " << ui::status_pending(ev.operation) << "\n";
            }

            // Phase-based rendering
            if (ev.phase == "completed") {
                progressState->liveLine.finish();
                if (onlyQueued(ev.operation, ev.message)) {
                    std::cout << "    " << ui::status_info(ev.message) << "\n";
                } else if (ev.succeeded > 0 || ev.failed > 0) {
                    std::cout << "    " << ui::status_ok("Done") << "  processed=" << ev.processed
                              << " ok=" << ev.succeeded << " failed=" << ev.failed;
                    if (ev.skipped > 0)
                        std::cout << " skipped=" << ev.skipped;
                    std::cout << "\n";
                } else if (!ev.message.empty()) {
                    std::cout << "    " << ev.message << "\n";
                }
            } else if (ev.phase == "error") {
                progressState->liveLine.finish();
                std::cout << "    " << ui::status_warning(ev.message) << "\n";
            } else if (ev.phase == "repairing") {
                std::ostringstream line;
                line << "    ";
                if (ev.total > 0) {
                    line << "[" << ev.processed << "/" << ev.total << "] ";
                }
                if (!ev.message.empty()) {
                    line << ev.message;
                } else if (!ev.phase.empty()) {
                    line << ev.phase;
                }
                progressState->liveLine.update(line.str());
            }
        };

        // Execute the RPC call
        auto prom = std::make_shared<std::promise<Result<RepairResponse>>>();
        auto fut = prom->get_future();
        boost::asio::co_spawn(
            getExecutor(),
            [leaseHandle, req, prom, onEvent, progressState,
             nowMillis]() mutable -> boost::asio::awaitable<void> {
                try {
                    auto& client = **leaseHandle;
                    auto onActivity = [progressState, nowMillis]() {
                        progressState->lastProgressAtMs.store(nowMillis(),
                                                              std::memory_order_relaxed);
                    };
                    auto r = co_await client.callRepair(req, onEvent, onActivity);
                    prom->set_value(std::move(r));
                } catch (const std::exception& e) {
                    prom->set_value(Error{ErrorCode::InternalError,
                                          std::string("Repair awaitable threw: ") + e.what()});
                } catch (...) {
                    prom->set_value(Error{ErrorCode::InternalError,
                                          "Repair awaitable threw unknown exception"});
                }
                co_return;
            },
            boost::asio::detached);

        std::chrono::milliseconds localWaitTimeout = cfg.requestTimeout;
        if (const auto envMs = yams::config::getenv_optional("YAMS_REPAIR_RPC_TIMEOUT_MS")) {
            try {
                auto parsed = std::stoll(*envMs);
                if (parsed > 0) {
                    localWaitTimeout = std::chrono::milliseconds(parsed);
                }
            } catch (...) { // NOLINT(bugprone-empty-catch)
                // Intentional best-effort path; keep the primary operation unaffected.
            }
        }

        std::optional<Result<RepairResponse>> res;
        constexpr auto kPollInterval = std::chrono::milliseconds(500);
        while (fut.wait_for(kPollInterval) != std::future_status::ready) {
            const auto idleFor = std::chrono::milliseconds(
                nowMillis() - progressState->lastProgressAtMs.load(std::memory_order_relaxed));
            if (idleFor >= localWaitTimeout) {
                std::string op;
                std::string phase;
                std::string message;
                uint64_t processed = 0;
                uint64_t total = 0;
                {
                    std::lock_guard<std::mutex> lock(progressState->mutex);
                    progressState->timedOut.store(true, std::memory_order_release);
                    progressState->liveLine.finish();
                    op = progressState->lastObservedOperation;
                    phase = progressState->lastPhase;
                    message = progressState->lastMessage;
                    processed = progressState->lastProcessed;
                    total = progressState->lastTotal;
                }

                const auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
                    std::chrono::steady_clock::now() - startTime);
                std::string timeoutMessage = "Repair RPC timed out after " +
                                             std::to_string(localWaitTimeout.count()) +
                                             "ms without progress";
                if (!op.empty()) {
                    timeoutMessage += " (last phase: " + op;
                    if (!phase.empty())
                        timeoutMessage += "/" + phase;
                    if (total > 0)
                        timeoutMessage +=
                            " " + std::to_string(processed) + "/" + std::to_string(total);
                    timeoutMessage += ")";
                }
                if (!message.empty())
                    timeoutMessage += ": " + message;
                timeoutMessage +=
                    ". Total elapsed=" + std::to_string(elapsed.count()) +
                    "s. Increase YAMS_REPAIR_RPC_TIMEOUT_MS if work is still progressing.";

                res = Result<RepairResponse>(Error{ErrorCode::Timeout, timeoutMessage});
                break;
            }
        }

        if (!res.has_value()) {
            res = fut.get();
        }

        {
            std::lock_guard<std::mutex> lock(progressState->mutex);
            progressState->liveLine.finish();
        }

        if (!res.value()) {
            return Error{res.value().error().code, res.value().error().message};
        }

        const auto& resp = res.value().value();

        // Check if repair was rejected because another is already in progress
        if (!resp.success && resp.operationResults.empty() && !resp.errors.empty()) {
            bool alreadyRunning = false;
            for (const auto& e : resp.errors) {
                if (e.find("already in progress") != std::string::npos) {
                    alreadyRunning = true;
                    break;
                }
            }
            if (alreadyRunning) {
                std::cout << "\n"
                          << ui::status_info(
                                 "A repair operation is already running. "
                                 "Please wait for it to finish before starting another.")
                          << "\n";
                return Result<void>();
            }
        }

        // Final summary
        std::cout << "\n" << ui::horizontal_rule(60, '=') << "\n";

        if (!resp.errors.empty()) {
            std::cout << ui::status_warning("Some repair operations failed:") << "\n";
            for (const auto& err : resp.errors) {
                std::cout << "  - " << err << "\n";
            }
        }

        // Per-operation results table
        if (!resp.operationResults.empty()) {
            std::cout << "\n";
            for (const auto& op : resp.operationResults) {
                std::vector<ui::Row> rows;
                rows.push_back({op.operation, "", ""});
                rows.push_back({"  Processed", std::to_string(op.processed), ""});
                rows.push_back({onlyQueued(op.operation, op.message) ? "  Queued" : "  Succeeded",
                                std::to_string(op.succeeded), ""});
                if (op.failed > 0)
                    rows.push_back(
                        {"  Failed", ui::colorize(std::to_string(op.failed), ui::Ansi::RED), ""});
                if (op.skipped > 0)
                    rows.push_back({"  Skipped", std::to_string(op.skipped), ""});
                if (!op.message.empty())
                    rows.push_back({"  Note", op.message, ""});
                ui::render_rows(std::cout, rows);
            }
        }

        // Overall
        std::cout << "\n  Total: " << resp.totalOperations << " operations, " << resp.totalSucceeded
                  << " succeeded, " << resp.totalFailed << " failed";
        if (resp.totalSkipped > 0)
            std::cout << ", " << resp.totalSkipped << " skipped";
        std::cout << "\n";

        if (resp.success) {
            std::cout << ui::status_ok("All repair operations completed successfully") << "\n";
            return Result<void>();
        }

        std::cout << ui::status_warning("Repair completed with errors") << "\n";
        return Error{ErrorCode::InternalError, "Repair completed with errors"};
    }

private:
    YamsCLI* cli_ = nullptr;
    bool repairOrphans_ = false;
    bool repairMime_ = false;
    bool repairChunks_ = false;
    bool repairEmbeddings_ = false;
    bool repairFts5_ = false;
    bool optimizeDb_ = false;
    bool repairDownloads_ = false;
    bool repairPathTree_ = false;
    bool repairBlockRefs_ = false;
    bool repairStuckDocs_ = false;
    bool repairGraph_ = false;
    bool repairTopology_ = false;
    bool repairP2p_ = false;
    bool repairDedupe_ = false;
    bool foreground_ = false;
    std::vector<std::string> includeMime_;
    std::string embeddingModel_;
    bool repairAll_ = false;
    bool dryRun_ = false;
    bool verbose_ = false;
    bool force_ = false;
    bool removeCorrupt_ = false;
    int32_t maxRetries_ = 3;
};

// Factory function
std::unique_ptr<ICommand> createRepairCommand() {
    return std::make_unique<RepairCommand>();
}

yams::daemon::RepairRequest buildRepairRequestFromCli(const std::vector<const char*>& argv) {
    CLI::App app{"yams"};
    RepairCommand cmd;
    cmd.registerCommand(app, /*cli*/ nullptr);
    if (auto* sub = app.get_subcommand("repair")) {
        sub->callback([]() {});
    }
    app.parse(static_cast<int>(argv.size()), const_cast<char**>(argv.data()));
    return cmd.buildRequest();
}

} // namespace yams::cli
