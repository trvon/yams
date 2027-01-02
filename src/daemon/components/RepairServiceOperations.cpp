#include "RepairServiceInternal.h"

#include <yams/common/hash_predicates.h>
#include <yams/compression/compression_header.h>
#include <yams/compression/framed_payload.h>
#include <yams/daemon/components/db_recovery.h>
#include <yams/daemon/components/db_salvage.h>
#include <yams/daemon/components/GraphComponent.h>
#include <yams/daemon/components/InternalEventBus.h>
#include <yams/daemon/components/MetadataWriteFacade.h>
#include <yams/daemon/components/PostIngestQueue.h>
#include <yams/daemon/components/RepairService.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/StateComponent.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/components/TuningManager.h>
#include <yams/daemon/components/WriteCoordinator.h>
#include <yams/daemon/resource/model_provider.h>
#include <yams/detection/file_type_detector.h>
#include <yams/extraction/content_extractor.h>
#include <yams/extraction/extraction_util.h>
#include <yams/manifest/manifest_manager.h>
#include <yams/metadata/document_metadata.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/query_helpers.h>
#include <yams/repair/embedding_repair_util.h>
#include <yams/storage/block_reference_repair.h>
#include <yams/storage/storage_engine.h>
#include <yams/vector/vector_database.h>

#include <spdlog/spdlog.h>
#include <yams/profiling.h>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/use_future.hpp>

#include <sqlite3.h>
#include <algorithm>
#include <cctype>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <mutex>
#include <set>
#include <span>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>

namespace yams::daemon {

using detail::queueWithBackoff;
using detail::submitRepairStatusUpdate;

namespace {

constexpr size_t kMaxTextToPersistInMetadataBytes =
    16ULL * 1024ULL * 1024ULL; // 16 MiB (best-effort)

inline void emitRepairProgress(const RepairService::ProgressFn& progress, const char* operation,
                               std::string phase, std::uint64_t processed, std::uint64_t total,
                               std::uint64_t succeeded, std::uint64_t failed, std::uint64_t skipped,
                               std::string message) {
    if (!progress) {
        return;
    }
    RepairEvent ev;
    ev.phase = std::move(phase);
    ev.operation = operation;
    ev.processed = processed;
    ev.total = total;
    ev.succeeded = succeeded;
    ev.failed = failed;
    ev.skipped = skipped;
    ev.message = std::move(message);
    progress(ev);
}

/// RAII SQLite handle for bounded live-safe maintenance operations (optimize / refs prune).
class SqliteMaintenanceHandle {
public:
    SqliteMaintenanceHandle() = default;
    ~SqliteMaintenanceHandle() { close(); }
    SqliteMaintenanceHandle(const SqliteMaintenanceHandle&) = delete;
    SqliteMaintenanceHandle& operator=(const SqliteMaintenanceHandle&) = delete;

    bool open(const std::filesystem::path& path, const char* label, std::string& failMsg) {
        if (sqlite3_open_v2(path.string().c_str(), &db_, SQLITE_OPEN_READWRITE, nullptr) !=
            SQLITE_OK) {
            failMsg += std::string(label) + ": failed to open; ";
            close();
            return false;
        }
        sqlite3_busy_timeout(db_, 5000);
        return true;
    }

    void close() {
        if (db_) {
            sqlite3_progress_handler(db_, 0, nullptr, nullptr);
            sqlite3_close_v2(db_);
            db_ = nullptr;
        }
    }

    [[nodiscard]] sqlite3* get() const noexcept { return db_; }

    std::optional<std::int64_t> queryInt64(const char* sql) const {
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
            return std::nullopt;
        }
        std::optional<std::int64_t> out;
        if (sqlite3_step(stmt) == SQLITE_ROW && sqlite3_column_type(stmt, 0) != SQLITE_NULL) {
            out = sqlite3_column_int64(stmt, 0);
        }
        sqlite3_finalize(stmt);
        return out;
    }

    bool tableExists(const char* name) const {
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_,
                               "SELECT 1 FROM sqlite_master WHERE type='table' AND name=? LIMIT 1",
                               -1, &stmt, nullptr) != SQLITE_OK) {
            return false;
        }
        sqlite3_bind_text(stmt, 1, name, -1, SQLITE_STATIC);
        const bool exists = (sqlite3_step(stmt) == SQLITE_ROW);
        sqlite3_finalize(stmt);
        return exists;
    }

    bool hasAnyRow(const char* sql) const {
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr) != SQLITE_OK) {
            return false;
        }
        const bool found = (sqlite3_step(stmt) == SQLITE_ROW);
        sqlite3_finalize(stmt);
        return found;
    }

    bool exec(const char* sql, const char* label, std::string& failMsg, bool recordFailure = true,
              const char* errLabel = nullptr) const {
        char* errMsg = nullptr;
        if (sqlite3_exec(db_, sql, nullptr, nullptr, &errMsg) == SQLITE_OK) {
            return true;
        }
        std::string error = errMsg ? errMsg : sqlite3_errmsg(db_);
        sqlite3_free(errMsg);
        if (recordFailure) {
            failMsg += std::string(label) + ": " + (errLabel ? errLabel : sql) +
                       " failed: " + error + "; ";
        }
        return false;
    }

    void checkpointWalPassive(const char* label) const {
        int walLog = 0;
        int walCkpt = 0;
        sqlite3_wal_checkpoint_v2(db_, nullptr, SQLITE_CHECKPOINT_PASSIVE, &walLog, &walCkpt);
        spdlog::info("[Optimize] {} WAL checkpoint: log={} checkpointed={}", label, walLog,
                     walCkpt);
    }

    bool runPragmaOptimize(const char* label, std::string& failMsg) const {
        const bool ok = exec("PRAGMA analysis_limit=1000", label, failMsg) &&
                        exec("PRAGMA optimize", label, failMsg);
        if (ok) {
            spdlog::info("[Optimize] {} PRAGMA optimize completed", label);
        }
        return ok;
    }

private:
    sqlite3* db_{nullptr};
};

std::string normalizedRepairExtension(const metadata::DocumentInfo& doc) {
    std::string extension = doc.fileExtension;
    if (extension.empty()) {
        auto pos = doc.fileName.rfind('.');
        if (pos != std::string::npos)
            extension = doc.fileName.substr(pos);
    }
    if (extension.empty())
        return {};
    if (extension.front() != '.')
        extension.insert(extension.begin(), '.');
    std::transform(extension.begin(), extension.end(), extension.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return extension;
}

bool shouldRedetectMime(const metadata::DocumentInfo& doc) {
    if (doc.mimeType.empty() || doc.mimeType == "application/octet-stream")
        return true;

    if (doc.mimeType != "text/plain")
        return false;

    const auto extension = normalizedRepairExtension(doc);
    if (extension.empty())
        return true;

    const auto hintedMime = detection::FileTypeDetector::getMimeTypeFromExtension(extension);
    return !hintedMime.empty() && hintedMime != "text/plain";
}

std::string bestEffortMimeForDocument(const metadata::DocumentInfo& doc,
                                      const std::shared_ptr<api::IContentStore>& store) {
    try {
        (void)detection::FileTypeDetector::initializeWithMagicNumbers();
        auto& detector = detection::FileTypeDetector::instance();
        const auto extension = normalizedRepairExtension(doc);
        const auto hintedMime =
            extension.empty() ? std::string{}
                              : detection::FileTypeDetector::getMimeTypeFromExtension(extension);

        if (store) {
            // MIME repair only needs the leading magic bytes. Avoid materializing full objects
            // here: `repair --all` can scan large corpora and full reads can stall streaming
            // progress or exhaust daemon memory, surfacing to the CLI as an IPC EOF if the daemon
            // is killed.
            constexpr std::size_t kMimeSniffBytes = 8192;
            auto bytesResult = store->retrieveBytesPrefix(doc.sha256Hash, kMimeSniffBytes);
            if (bytesResult && !bytesResult.value().empty()) {
                const auto& bytes = bytesResult.value();
                auto detected = detector.detectFromBuffer(
                    std::span<const std::byte>(bytes.data(), bytes.size()));
                if (detected) {
                    std::string mime = detected.value().mimeType;
                    if (!hintedMime.empty() && hintedMime != "application/octet-stream") {
                        const auto detectedType = detector.getFileTypeCategory(mime);
                        const auto hintedType = detector.getFileTypeCategory(hintedMime);
                        if (mime.empty() || mime == "application/octet-stream" ||
                            (mime == "text/plain" && hintedMime != "text/plain") ||
                            (detectedType == "executable" && hintedType == "executable" &&
                             mime != hintedMime)) {
                            mime = hintedMime;
                        }
                    }
                    if (!mime.empty())
                        return mime;
                }
            }
        }

        if (!doc.filePath.empty() && std::filesystem::exists(doc.filePath)) {
            if (auto detected = detector.detectFromFile(doc.filePath)) {
                const auto& mime = detected.value().mimeType;
                if (!mime.empty())
                    return mime;
            }
        }

        if (!extension.empty()) {
            const auto mime = hintedMime;
            if (!mime.empty())
                return mime;
        }
    } catch (const std::exception& e) {
        spdlog::debug("RepairService: MIME sniff failed for {}: {}", doc.sha256Hash, e.what());
    } catch (...) {
        spdlog::debug("RepairService: MIME sniff failed for {}: unknown exception", doc.sha256Hash);
    }

    return "application/octet-stream";
}

} // namespace

// ============================================================================
// On-demand Repair (RPC entry point)
// ============================================================================

RepairService::RepairExecutionGuard::RepairExecutionGuard(RepairService& owner) {
    if (!owner.repairGate_.transition(RepairGateState::Idle, RepairGateState::OnDemand)) {
        return;
    }

    try {
        std::lock_guard<std::mutex> lock(owner.activeRepairMutex_);
        ++owner.activeRepairExecutions_;
    } catch (...) {
        (void)owner.repairGate_.transition(RepairGateState::OnDemand, RepairGateState::Idle);
        throw;
    }
    owner_ = &owner;
    if (owner.state_) {
        owner.state_->stats.repairInProgress.store(true, std::memory_order_relaxed);
    }
}

RepairService::RepairExecutionGuard::~RepairExecutionGuard() {
    if (!owner_) {
        return;
    }

    (void)owner_->repairGate_.transition(RepairGateState::OnDemand, RepairGateState::Idle);
    if (owner_->state_) {
        owner_->state_->stats.repairInProgress.store(false, std::memory_order_relaxed);
    }
    owner_->endRepairOperation();
    {
        std::lock_guard<std::mutex> lock(owner_->activeRepairMutex_);
        if (owner_->activeRepairExecutions_ > 0) {
            --owner_->activeRepairExecutions_;
        }
    }
    owner_->activeRepairCv_.notify_all();
}

RepairService::RepairRun::RepairRun(RepairService& owner, ProgressFn progress,
                                    std::atomic<bool>* cancelRequested)
    : owner_(owner), progress_(std::move(progress)), cancelRequested_(cancelRequested) {}

bool RepairService::RepairRun::isCanceled() const noexcept {
    return cancelRequested_ && cancelRequested_->load(std::memory_order_relaxed);
}

void RepairService::RepairRun::emitCancellation(std::string_view operation) {
    errors_.push_back("Repair canceled");
    if (!progress_) {
        return;
    }
    RepairEvent event;
    event.phase = "error";
    event.operation = operation;
    event.message = "Repair canceled";
    progress_(event);
}

bool RepairService::RepairRun::begin(std::string_view operation) {
    if (isCanceled()) {
        emitCancellation(operation);
        return false;
    }
    if (progress_) {
        RepairEvent event;
        event.phase = "repairing";
        event.operation = operation;
        event.message = "Starting " + std::string(operation) + "...";
        progress_(event);
    }
    owner_.beginRepairOperation(operation);
    return true;
}

bool RepairService::RepairRun::complete(std::string_view operation, RepairOperationResult result) {
    owner_.endRepairOperation();
    ++response_.totalOperations;
    response_.totalSucceeded += result.succeeded;
    response_.totalFailed += result.failed;
    response_.totalSkipped += result.skipped;
    if (result.failed > 0 && !result.message.empty()) {
        errors_.push_back(std::string(operation) + ": " + result.message);
    }
    if (progress_) {
        RepairEvent event;
        event.phase = "completed";
        event.operation = operation;
        event.processed = result.processed;
        event.succeeded = result.succeeded;
        event.failed = result.failed;
        event.skipped = result.skipped;
        event.message = result.message;
        progress_(event);
    }
    results_.push_back(std::move(result));
    if (isCanceled()) {
        emitCancellation(operation);
        return false;
    }
    return true;
}

RepairResponse RepairService::RepairRun::finish() {
    response_.success = errors_.empty();
    response_.errors = std::move(errors_);
    response_.operationResults = std::move(results_);
    return std::move(response_);
}

void RepairService::registerDefaultOperations() {
    auto add = [&](std::string name, int priority, OperationRegistry::MatchFn matches,
                   OperationRegistry::SyncRunFn run,
                   OperationRegistry::AsyncRunFn runAsync = nullptr) {
        operationRegistry_.upsert(OperationRegistry::Entry{
            .name = std::move(name),
            .priority = priority,
            .enabled = true,
            .matches = std::move(matches),
            .run = std::move(run),
            .runAsync = std::move(runAsync),
        });
    };

    auto makeGovernance = [](RepairOperationContext& ctx) {
        return RepairScanGovernance{ctx.request.foreground, ctx.cancelRequested,
                                    &ctx.scanHostAdmitted};
    };

    add(
        "stuck_docs", 130, [](const RepairRequest& r) { return r.repairStuckDocs || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return recoverStuckDocuments(ctx.request, ctx.progress, makeGovernance(ctx));
        },
        [this, makeGovernance](
            RepairOperationContext& ctx) -> boost::asio::awaitable<RepairOperationResult> {
            co_return co_await recoverStuckDocumentsAsync(
                ctx.request, ctx.progress, ctx.cancelRequested, -1, makeGovernance(ctx));
        });
    add(
        "orphans", 120, [](const RepairRequest& r) { return r.repairOrphans || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return cleanOrphanedMetadata(ctx.request.dryRun, ctx.request.verbose,
                                         ctx.request.removeCorrupt, ctx.progress,
                                         makeGovernance(ctx));
        });
    add(
        "mime", 110, [](const RepairRequest& r) { return r.repairMime || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return repairMimeTypes(ctx.request.dryRun, ctx.request.verbose, ctx.progress,
                                   makeGovernance(ctx));
        });
    add(
        "downloads", 100, [](const RepairRequest& r) { return r.repairDownloads || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return repairDownloads(ctx.request.dryRun, ctx.request.verbose, ctx.progress,
                                   makeGovernance(ctx));
        });
    add(
        "path_tree", 90, [](const RepairRequest& r) { return r.repairPathTree || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return rebuildPathTree(ctx.request.dryRun, ctx.progress, ctx.cancelRequested,
                                   makeGovernance(ctx));
        });
    add(
        "dedupe", 80, [](const RepairRequest& r) { return r.repairDedupe || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return applySemanticDedupe(ctx.request, ctx.progress, makeGovernance(ctx));
        });
    add(
        "chunks", 70, [](const RepairRequest& r) { return r.repairChunks || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return cleanOrphanedChunks(ctx.request.dryRun, ctx.request.verbose, ctx.progress,
                                       kDefaultOrphanChunkGracePeriod, makeGovernance(ctx));
        });
    add(
        "block_refs", 60, [](const RepairRequest& r) { return r.repairBlockRefs || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return repairBlockReferences(ctx.request.dryRun, ctx.request.verbose, ctx.progress,
                                         ctx.cancelRequested, makeGovernance(ctx));
        });
    add(
        "graph", 50, [](const RepairRequest& r) { return r.repairGraph || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return repairKnowledgeGraph(ctx.request, ctx.progress, ctx.cancelRequested,
                                        makeGovernance(ctx));
        });
    add(
        "fts5", 40, [](const RepairRequest& r) { return r.repairFts5 || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return rebuildFts5Index(ctx.request, ctx.progress, ctx.cancelRequested,
                                    makeGovernance(ctx));
        });
    add(
        "embeddings", 30, [](const RepairRequest& r) { return r.repairEmbeddings || r.repairAll; },
        [this, makeGovernance](RepairOperationContext& ctx) {
            return generateMissingEmbeddings(ctx.request, ctx.progress, ctx.cancelRequested,
                                             makeGovernance(ctx));
        },
        [this, makeGovernance](
            RepairOperationContext& ctx) -> boost::asio::awaitable<RepairOperationResult> {
            co_return co_await generateMissingEmbeddingsAsync(
                ctx.request, ctx.progress, ctx.cancelRequested, makeGovernance(ctx));
        });
    add(
        "topology", 20, [](const RepairRequest& r) { return r.repairTopology; },
        [this](RepairOperationContext& ctx) {
            return rebuildTopologyArtifacts(ctx.request, ctx.progress);
        });
    add(
        "p2p", 15, [](const RepairRequest& r) { return r.repairP2p; },
        [this](RepairOperationContext& ctx) {
            return repairP2pWatermark(ctx.request, ctx.progress);
        });
    add(
        "optimize", 10, [](const RepairRequest& r) { return r.optimizeDb || r.repairAll; },
        [this](RepairOperationContext& ctx) {
            return optimizeDatabase(ctx.request.dryRun, ctx.request.verbose, ctx.progress,
                                    ctx.cancelRequested);
        });
}

RepairResponse RepairService::executeRepair(const RepairRequest& request, ProgressFn progress,
                                            std::atomic<bool>* cancelRequested) {
    RepairExecutionGuard executionGuard(*this);
    if (!executionGuard) {
        RepairResponse busy;
        busy.success = false;
        busy.errors.push_back(repairBusyMessage());
        spdlog::info("[RepairService] executeRepair rejected: repair already in progress");
        return busy;
    }

    RepairRun run(*this, std::move(progress), cancelRequested);
    RepairOperationContext ctx{request, run.progress(), cancelRequested};
    for (const auto& entry : operationRegistry_.plan(request)) {
        if (!run.begin(entry->name)) {
            break;
        }
        auto result = entry->run(ctx);
        if (!run.complete(entry->name, std::move(result))) {
            break;
        }
    }
    return run.finish();
}

boost::asio::awaitable<RepairResponse>
RepairService::executeRepairAsync(const RepairRequest& request, ProgressFn progress,
                                  std::atomic<bool>* cancelRequested) {
    RepairExecutionGuard executionGuard(*this);
    if (!executionGuard) {
        RepairResponse busy;
        busy.success = false;
        busy.errors.push_back(repairBusyMessage());
        spdlog::info("[RepairService] executeRepairAsync rejected: repair already in progress");
        co_return busy;
    }

    RepairRun run(*this, std::move(progress), cancelRequested);
    RepairOperationContext ctx{request, run.progress(), cancelRequested};
    for (const auto& entry : operationRegistry_.plan(request)) {
        if (!run.begin(entry->name)) {
            break;
        }
        RepairOperationResult result;
        if (!request.foreground && entry->runAsync) {
            result = co_await entry->runAsync(ctx);
        } else {
            result = entry->run(ctx);
        }
        if (!run.complete(entry->name, std::move(result))) {
            break;
        }
    }
    co_return run.finish();
}

// ============================================================================
// Stuck Document Recovery (NEW)
// ============================================================================

std::vector<RepairService::StuckDocumentInfo>
RepairService::detectStuckDocuments(int32_t maxRetries) {
    std::vector<StuckDocumentInfo> stuck;
    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!meta)
        return stuck;

    auto now = std::chrono::system_clock::now();
    auto threshold = std::chrono::duration_cast<std::chrono::seconds>(cfg_.stalledThreshold);
    auto cutoffEpoch =
        std::chrono::duration_cast<std::chrono::seconds>((now - threshold).time_since_epoch())
            .count();

    // Use targeted SQL queries for each stuck category instead of loading all docs.
    std::unordered_set<int64_t> seenDocIds;
    auto addUnique = [&](StuckDocumentInfo::Category cat, const metadata::DocumentInfo& d) {
        if (seenDocIds.insert(d.id).second) {
            stuck.push_back({cat, d.id, d.sha256Hash, d.filePath, d.repairAttempts});
        }
    };

    // Category 1: Failed extraction
    {
        metadata::DocumentQueryOptions opts;
        opts.extractionStatuses = {metadata::ExtractionStatus::Failed};
        opts.maxRepairAttempts = maxRetries;

        auto docsResult = meta->queryDocuments(opts);
        if (docsResult) {
            for (const auto& d : docsResult.value()) {
                addUnique(StuckDocumentInfo::FailedExtraction, d);
            }
        }
    }

    // Category 2: Ghost success (Success but no content row)
    {
        metadata::DocumentQueryOptions opts;
        opts.extractionStatuses = {metadata::ExtractionStatus::Success};
        opts.maxRepairAttempts = maxRetries;
        opts.onlyMissingContent = true;

        auto docsResult = meta->queryDocuments(opts);
        if (docsResult) {
            for (const auto& d : docsResult.value()) {
                addUnique(StuckDocumentInfo::GhostSuccess, d);
            }
        }
    }

    // Category 3: Stalled Pending (indexed/modified before cutoff)
    {
        metadata::DocumentQueryOptions opts;
        opts.extractionStatuses = {metadata::ExtractionStatus::Pending};
        opts.maxRepairAttempts = maxRetries;
        opts.stalledBefore = cutoffEpoch;

        auto docsResult = meta->queryDocuments(opts);
        if (docsResult) {
            for (const auto& d : docsResult.value()) {
                addUnique(StuckDocumentInfo::StalledPending, d);
            }
        }
    }

    // Category 4: Stalled Processing (repairStatus stuck in Processing)
    {
        metadata::DocumentQueryOptions opts;
        opts.repairStatuses = {metadata::RepairStatus::Processing};
        opts.maxRepairAttempts = maxRetries;
        opts.repairAttemptedBefore = cutoffEpoch;

        auto docsResult = meta->queryDocuments(opts);
        if (docsResult) {
            for (const auto& d : docsResult.value()) {
                addUnique(StuckDocumentInfo::StalledProcessing, d);
            }
        }
    }

    return stuck;
}

namespace {
std::optional<std::string> checkRepairScanEntry(bool shuttingDown, bool foreground,
                                                std::atomic<bool>* cancelRequested,
                                                std::optional<bool>* hostAdmittedCache);
} // namespace

boost::asio::awaitable<RepairOperationResult>
RepairService::recoverStuckDocumentsAsync(const RepairRequest& req, const ProgressFn& progress,
                                          std::atomic<bool>* cancelRequested, int maxQueueRetries,
                                          RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "stuck_docs";
    governance.foreground = governance.foreground || req.foreground;
    if (!governance.cancelRequested) {
        governance.cancelRequested = cancelRequested;
    }

    auto isCanceled = [&]() {
        return cancelRequested && cancelRequested->load(std::memory_order_relaxed);
    };

    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!meta) {
        result.failed = 1;
        result.message = "Metadata repository not available";
        co_return result;
    }

    if (auto reason =
            checkRepairScanEntry(isShuttingDown(), governance.foreground,
                                 governance.cancelRequested, governance.hostAdmittedCache)) {
        result.failed = 1;
        result.message = std::move(*reason);
        co_return result;
    }

    auto* wc = ctx_.getWriteCoordinator ? ctx_.getWriteCoordinator() : nullptr;
    MetadataWriteFacade metaFacade(wc, meta.get());

    auto stuckDocs = detectStuckDocuments(req.maxRetries);
    result.processed = stuckDocs.size();

    if (stuckDocs.empty()) {
        result.message = "No stuck documents found";
        co_return result;
    }

    spdlog::info("RepairService: found {} stuck documents", stuckDocs.size());

    if (req.dryRun) {
        result.message = "Would recover " + std::to_string(stuckDocs.size()) + " stuck documents";
        result.skipped = stuckDocs.size();
        co_return result;
    }

    const std::size_t rpcCapacity = static_cast<std::size_t>(TuneAdvisor::postIngestRpcQueueMax());
    const bool useRpcChannel = (rpcCapacity > 0);
    auto postIngestChannel =
        InternalEventBus::instance().get_or_create_channel<InternalEventBus::PostIngestTask>(
            useRpcChannel ? "post_ingest_rpc" : "post_ingest",
            useRpcChannel ? rpcCapacity : std::size_t(4096));
    boost::asio::steady_timer timer(co_await boost::asio::this_coro::executor);

    for (std::size_t i = 0; i < stuckDocs.size(); ++i) {
        if (isCanceled()) {
            result.failed += (stuckDocs.size() - i);
            result.message = "Repair canceled";
            co_return result;
        }

        const auto& s = stuckDocs[i];
        InternalEventBus::PostIngestTask task;
        task.hash = s.hash;
        task.mime = "";

        const std::string jobLabel =
            std::string(useRpcChannel ? "post_ingest_rpc" : "post_ingest") + " stuck-doc " +
            std::to_string(i + 1) + "/" + std::to_string(stuckDocs.size());
        auto notifyQueueFull = [&progress]() {
            if (!progress)
                return;
            RepairEvent event;
            event.phase = "repairing";
            event.operation = "stuck_docs";
            event.message = "Waiting for post-ingest queue capacity";
            progress(event);
        };
        // Reset status before enqueuing so a fast PostIngest worker cannot race ahead and have
        // its ExtractionStatus::Success overwritten back to Pending.
        {
            auto docRes = meta->getDocument(s.docId);
            if (docRes && docRes.value().has_value()) {
                // NOLINTNEXTLINE(bugprone-unchecked-optional-access): checked above
                auto doc = docRes.value().value();
                doc.repairAttempts = s.repairAttempts + 1;
                doc.repairAttemptedAt = std::chrono::time_point_cast<std::chrono::seconds>(
                    std::chrono::system_clock::now());
                metadata::MetadataOpScope opScope("repair_attempt_update");
                (void)meta->updateDocument(doc);
            }
            metaFacade.updateExtractionStatus(s.docId, false, metadata::ExtractionStatus::Pending,
                                              "RepairService: recovery attempt");
            metaFacade.flush();
            submitRepairStatusUpdate(ctx_, meta, std::vector<std::string>{s.hash},
                                     metadata::RepairStatus::Pending,
                                     "RepairService::recovery/single");
        }
        const bool pushed =
            co_await queueWithBackoff(postIngestChannel, std::move(task), timer,
                                      shutdownState_ ? shutdownState_->running : running_, jobLabel,
                                      1, 500, 500, isCanceled, notifyQueueFull, maxQueueRetries);
        if (pushed) {
            TuningManager::notifyWakeup();
            if (ctx_.getPostIngestQueue) {
                if (auto piq = ctx_.getPostIngestQueue()) {
                    piq->notifyExtractionReady();
                }
            }
            ++result.succeeded;
        } else if (isCanceled()) {
            result.failed += (stuckDocs.size() - i);
            result.message = "Repair canceled";
            co_return result;
        } else {
            ++result.failed;
            spdlog::warn("RepairService: PostIngest channel full after retries, could not "
                         "re-enqueue {} (consider increasing YAMS_POST_INGEST_RPC_QUEUE_MAX)",
                         s.hash.substr(0, 12));
        }

        if (progress && ((i + 1) % 10 == 0 || i + 1 == stuckDocs.size())) {
            RepairEvent ev;
            ev.phase = "repairing";
            ev.operation = "stuck_docs";
            ev.processed = i + 1;
            ev.total = stuckDocs.size();
            ev.succeeded = result.succeeded;
            ev.failed = result.failed;
            progress(ev);
        }
    }
    metaFacade.flush();

    result.message = "Recovered " + std::to_string(result.succeeded) + " stuck documents";
    if (result.failed > 0) {
        result.message += " (" + std::to_string(result.failed) +
                          " could not be enqueued - re-run repair to retry)";
    }
    co_return result;
}

RepairOperationResult RepairService::recoverStuckDocuments(const RepairRequest& req,
                                                           const ProgressFn& progress,
                                                           RepairScanGovernance governance) {
    boost::asio::io_context io;
    auto fut = boost::asio::co_spawn(
        io, recoverStuckDocumentsAsync(req, progress, nullptr, /*maxQueueRetries=*/20, governance),
        boost::asio::use_future);
    io.run();
    return fut.get();
}

// ============================================================================
// Core Repair Operations
// ============================================================================

namespace {

constexpr std::size_t kRepairScanGovernanceStride = 256;

// Entry admission check for full-corpus repair scans. Defers under Critical/Emergency daemon
// pressure or admission throttling. Host-wide pressure deferral (DeferrableWork::RepairScan)
// applies only to background/non-foreground scans and is admitted at most once per repair run
// when hostAdmittedCache is provided (preventing repairAll from consuming a forced pass on the
// first operation and re-deferring the rest).
std::optional<std::string> checkRepairScanEntry(bool shuttingDown, bool foreground,
                                                std::atomic<bool>* cancelRequested,
                                                std::optional<bool>* hostAdmittedCache) {
    if (shuttingDown) {
        return std::string("Repair scan cancelled: service shutting down");
    }
    if (cancelRequested && cancelRequested->load(std::memory_order_relaxed)) {
        return std::string("Repair scan canceled");
    }
    auto& governor = ResourceGovernor::instance();
    if (!governor.canAdmitWork()) {
        return std::string("Repair scan deferred: system under resource pressure");
    }
    const auto pressure = governor.getPressureLevel();
    if (pressure >= ResourcePressureLevel::Critical) {
        return std::string("Repair scan deferred: ") + std::string(pressureLevelName(pressure)) +
               " resource pressure";
    }
    if (!foreground) {
        bool admitted = true;
        if (hostAdmittedCache) {
            if (!hostAdmittedCache->has_value()) {
                *hostAdmittedCache = governor.admitDeferrable(DeferrableWork::RepairScan);
            }
            admitted = **hostAdmittedCache;
        } else {
            admitted = governor.admitDeferrable(DeferrableWork::RepairScan);
        }
        if (!admitted) {
            return std::string("Repair scan deferred: host pressure elevated");
        }
    }
    return std::nullopt;
}

// Per-batch continuation check for an already-admitted full-corpus repair scan. Aborts cleanly on
// shutdown, explicit cancellation, or Critical/Emergency daemon pressure, and yields cooperatively
// under Warning pressure (or elevated host pressure for background scans).
std::optional<std::string> checkRepairScanContinue(bool shuttingDown, bool foreground,
                                                   std::atomic<bool>* cancelRequested) {
    if (shuttingDown) {
        return std::string("Repair scan cancelled: service shutting down");
    }
    if (cancelRequested && cancelRequested->load(std::memory_order_relaxed)) {
        return std::string("Repair scan canceled");
    }
    auto& governor = ResourceGovernor::instance();
    if (!governor.canAdmitWork()) {
        return std::string("Repair scan deferred mid-scan: system under resource pressure");
    }
    const auto pressure = governor.getPressureLevel();
    if (pressure >= ResourcePressureLevel::Critical) {
        return std::string("Repair scan deferred mid-scan: ") +
               std::string(pressureLevelName(pressure)) + " resource pressure";
    }
    if (pressure >= ResourcePressureLevel::Warning ||
        (!foreground && governor.hostPressureElevated())) {
        std::this_thread::yield();
    }
    return std::nullopt;
}

enum class PageScanStatus { Completed, Halted, QueryError };

/// Unified governance, keyset-paginated iteration, and progress harness for RepairService
/// corpus-scan operations. Enforces single-pass host-deferral admission, bounded mid-scan
/// preemption (stride=256), non-silent halt accounting, and monotonic keyset cursors.
class GovernedCorpusScan {
public:
    GovernedCorpusScan(const char* operation, std::function<bool()> isShuttingDown,
                       RepairScanGovernance governance, const RepairService::ProgressFn& progress,
                       std::size_t stride = kRepairScanGovernanceStride)
        : operation_(operation), isShuttingDown_(std::move(isShuttingDown)),
          governance_(governance), progress_(progress), stride_(std::max<std::size_t>(stride, 1)) {}

    [[nodiscard]] bool admit(RepairOperationResult& result) {
        if (auto reason =
                checkRepairScanEntry(isShuttingDown_(), governance_.foreground,
                                     governance_.cancelRequested, governance_.hostAdmittedCache)) {
            haltReason_ = *reason;
            result.failed = 1;
            result.message = std::move(*reason);
            return false;
        }
        return true;
    }

    [[nodiscard]] bool checkContinue(RepairOperationResult& result,
                                     std::optional<std::uint64_t> processedOverride = std::nullopt,
                                     std::uint64_t extraFailed = 0) {
        if (auto reason = checkRepairScanContinue(isShuttingDown_(), governance_.foreground,
                                                  governance_.cancelRequested)) {
            haltReason_ = *reason;
            if (processedOverride.has_value()) {
                result.processed = *processedOverride;
            }
            result.failed = std::max<std::uint64_t>(result.failed + extraFailed, 1);
            result.message = std::move(*reason);
            return false;
        }
        return true;
    }

    [[nodiscard]] bool checkStride(std::uint64_t count, RepairOperationResult& result,
                                   std::optional<std::uint64_t> processedOverride = std::nullopt,
                                   std::uint64_t extraFailed = 0) {
        if (count > 0 && (count % stride_) == 0) {
            return checkContinue(result, processedOverride, extraFailed);
        }
        return true;
    }

    [[nodiscard]] bool shouldContinueRaw() {
        if (auto reason = checkRepairScanContinue(isShuttingDown_(), governance_.foreground,
                                                  governance_.cancelRequested)) {
            if (!haltReason_) {
                haltReason_ = std::move(*reason);
            }
            return false;
        }
        return true;
    }

    [[nodiscard]] const std::optional<std::string>& haltReason() const noexcept {
        return haltReason_;
    }

    void emitProgress(const RepairOperationResult& result, std::uint64_t processed,
                      std::uint64_t total, std::string message,
                      std::string phase = "repairing") const {
        emitRepairProgress(progress_, operation_, std::move(phase), processed, total,
                           result.succeeded, result.failed, result.skipped, std::move(message));
    }

    /// Keyset-paginated (`orderByIdAsc`, `idGreaterThan`) document batch iterator.
    /// Avoids both O(N^2) OFFSET scans and full-corpus RAM materialization.
    /// `onBatch` returns `true` to continue to the next page, or `false` if it halted early.
    template <typename BatchFn>
    PageScanStatus forEachDocumentPage(metadata::IMetadataRepository& meta,
                                       metadata::DocumentQueryOptions baseOpts, int pageSize,
                                       RepairOperationResult& result, BatchFn&& onBatch) {
        std::int64_t lastId = 0;
        bool firstPage = true;
        while (true) {
            if (!firstPage && !checkContinue(result)) {
                return PageScanStatus::Halted;
            }
            metadata::DocumentQueryOptions opts = baseOpts;
            opts.orderByIdAsc = true;
            opts.limit = pageSize;
            opts.offset = 0;
            if (!firstPage) {
                opts.idGreaterThan = lastId;
            }
            auto batchResult = meta.queryDocuments(opts);
            if (!batchResult) {
                queryError_ = batchResult.error().message;
                return PageScanStatus::QueryError;
            }
            auto& batch = batchResult.value();
            if (batch.empty()) {
                return PageScanStatus::Completed;
            }
            const bool hasMore = static_cast<int>(batch.size()) >= pageSize;
            lastId = batch.back().id;
            firstPage = false;
            if (!onBatch(batch)) {
                return PageScanStatus::Halted;
            }
            if (!hasMore) {
                return PageScanStatus::Completed;
            }
        }
    }

    [[nodiscard]] const std::string& queryError() const noexcept { return queryError_; }

private:
    const char* operation_;
    std::function<bool()> isShuttingDown_;
    RepairScanGovernance governance_;
    const RepairService::ProgressFn& progress_;
    std::size_t stride_;
    std::optional<std::string> haltReason_;
    std::string queryError_;
};

/// Read, optionally CNRK-decompress, and deserialize a manifest file on disk.
Result<manifest::Manifest> decodeManifestFile(manifest::ManifestManager& manifests,
                                              const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    std::vector<char> raw((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    if (in.bad()) {
        return Error{ErrorCode::IOError, "read failed"};
    }
    const auto rawBytes = std::as_bytes(std::span(raw));
    std::vector<std::byte> decodedPayload;
    auto manifestBytes = rawBytes;
    if (rawBytes.size() >= compression::CompressionHeader::SIZE &&
        compression::CompressionHeader::parse(rawBytes.first(compression::CompressionHeader::SIZE))
            .has_value()) {
        auto decoded = compression::decodeFramedPayload(rawBytes);
        if (!decoded) {
            return decoded.error();
        }
        decodedPayload = std::move(decoded).value();
        manifestBytes = decodedPayload;
    }
    return manifests.deserialize(manifestBytes);
}

} // namespace

RepairOperationResult RepairService::cleanOrphanedMetadata(bool dryRun, bool verbose,
                                                           bool removeCorrupt, ProgressFn progress,
                                                           RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "orphans";

    auto store = ctx_.getContentStore ? ctx_.getContentStore() : nullptr;
    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!store || !meta) {
        result.message = "Store or metadata not available";
        return result;
    }

    GovernedCorpusScan scan("orphans", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    // Phase 1: Quick-check if salvage is needed, then optionally salvage documents
    // from corrupt metadata DBs before scanning for orphans.  Skip salvage entirely
    // when all corrupt-DB documents are already present in the current DB.
    size_t salvagedCount = 0;
    if (!dryRun) {
        namespace fs = std::filesystem;
        fs::path dbPath = cfg_.dataDir / kMetadataDbFileName;
        if (fs::exists(dbPath)) {
            auto qc = quickCheckSalvageNeeded(cfg_.dataDir, dbPath);
            if (qc.needsSalvage) {
                spdlog::info("[RepairService] Salvage needed: corrupt DB(s) have {} doc(s) "
                             "more than current DB ({})",
                             qc.maxCorruptCount - qc.currentDocCount, qc.currentDocCount);
                SalvageProgressFn salvageProgress;
                if (progress) {
                    salvageProgress = [&progress](const std::string& phase,
                                                  const std::string& message, uint64_t proc,
                                                  uint64_t total) {
                        RepairEvent ev;
                        ev.phase = phase;
                        ev.operation = "orphans";
                        ev.processed = proc;
                        ev.total = total;
                        ev.message = message;
                        progress(ev);
                    };
                }
                auto salvaged = salvageFromAllCorruptDbs(cfg_.dataDir, dbPath, salvageProgress);
                salvagedCount = salvaged.combined.documentsSalvaged;
                if (salvagedCount > 0) {
                    spdlog::info("[RepairService] Salvage recovered {} document(s) "
                                 "from {} corrupt DB(s)",
                                 salvagedCount, salvaged.salvagedPaths.size());
                }
            } else {
                spdlog::info("[RepairService] Salvage not needed "
                             "(all {} docs already in current DB)",
                             qc.currentDocCount);
            }
        }
    }

    // Phase 2: Stream documents in keyset-paginated batches to avoid full-corpus RAM spikes.
    constexpr int kOrphanBatchSize = 5000;
    std::vector<int64_t> orphanedIds;
    std::size_t uncheckable = 0;
    std::size_t scanned = 0;
    const auto pageStatus = scan.forEachDocumentPage(
        *meta, metadata::DocumentQueryOptions{}, kOrphanBatchSize, result,
        [&](const std::vector<metadata::DocumentInfo>& batch) {
            for (const auto& doc : batch) {
                if (!scan.checkStride(scanned, result, scanned, uncheckable)) {
                    return false;
                }
                ++scanned;
                auto existsResult = store->exists(doc.sha256Hash);
                if (!existsResult) {
                    // A failed check is not evidence the blob is gone; never delete on it.
                    ++uncheckable;
                    spdlog::warn("[RepairService] Orphan check skipped {}: {}", doc.sha256Hash,
                                 existsResult.error().message);
                    continue;
                }
                if (!existsResult.value())
                    orphanedIds.push_back(doc.id);
            }
            return true;
        });
    if (pageStatus == PageScanStatus::QueryError) {
        result.message = "Failed to query: " + scan.queryError();
        return result;
    }
    if (pageStatus == PageScanStatus::Halted) {
        result.processed = scanned;
        result.failed = std::max<uint64_t>(result.failed + uncheckable, 1);
        return result;
    }
    result.failed += uncheckable;
    result.processed = scanned;

    if (orphanedIds.empty()) {
        result.message = "No orphaned entries";
    } else if (dryRun) {
        result.skipped = orphanedIds.size();
        result.message = "Would clean " + std::to_string(orphanedIds.size()) + " orphans";
    } else {
        metadata::MetadataOpScope opScope("repair_orphan_cleanup");
        auto batchResult = meta->deleteDocumentsBatch(orphanedIds);
        if (batchResult) {
            result.succeeded = batchResult.value();
        } else {
            for (int64_t id : orphanedIds) {
                auto del = meta->deleteDocument(id);
                if (del)
                    result.succeeded++;
                else
                    result.failed++;
            }
        }
        result.message = "Cleaned " + std::to_string(result.succeeded) + " orphans";
    }

    if (uncheckable > 0) {
        result.message +=
            ", " + std::to_string(uncheckable) + " kept because their content could not be checked";
    }
    if (salvagedCount > 0) {
        result.message +=
            ", salvaged " + std::to_string(salvagedCount) + " documents from corrupt DBs";
    }

    // Phase 3: If requested, remove corrupt DB files whose salvage is confirmed. The explicit
    // request waives the retention window but never the evidence that every document is in the
    // live DB; anything else is kept and reported.
    if (!dryRun && removeCorrupt) {
        auto cleanup =
            removeSalvagedCorruptDbs(cfg_.dataDir / kMetadataDbFileName, std::chrono::seconds{0});
        if (!cleanup.removed.empty()) {
            spdlog::info("[RepairService] Removed {} corrupt DB file(s)", cleanup.removed.size());
            result.message +=
                ", removed " + std::to_string(cleanup.removed.size()) + " corrupt DB file(s)";
        }
        if (!cleanup.retained.empty()) {
            result.message += ", kept " + std::to_string(cleanup.retained.size()) +
                              " corrupt DB file(s) whose salvage is not confirmed";
        }
        for (const auto& err : cleanup.errors) {
            spdlog::warn("[RepairService] Corrupt DB removal error: {}", err);
        }
    }

    return result;
}

RepairOperationResult RepairService::repairMimeTypes(bool dryRun, bool verbose, ProgressFn progress,
                                                     RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "mime";

    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!meta) {
        result.message = "Metadata not available";
        return result;
    }

    GovernedCorpusScan scan("mime", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    auto* wc = ctx_.getWriteCoordinator ? ctx_.getWriteCoordinator() : nullptr;
    MetadataWriteFacade metaFacade(wc, meta.get());

    auto store = ctx_.getContentStore ? ctx_.getContentStore() : nullptr;
    auto vectorDb = ctx_.getVectorDatabase ? ctx_.getVectorDatabase() : nullptr;
    (void)detection::FileTypeDetector::initializeWithMagicNumbers();
    auto& detector = detection::FileTypeDetector::instance();

    constexpr int kBatchSize = 5000;
    constexpr uint64_t kProgressStride = 100;

    uint64_t totalScanned = 0;
    uint64_t totalCandidates = 0;
    const auto pageStatus = scan.forEachDocumentPage(
        *meta, metadata::DocumentQueryOptions{}, kBatchSize, result,
        [&](const std::vector<metadata::DocumentInfo>& batch) {
            std::vector<std::pair<metadata::DocumentInfo, std::string>> toRepair;
            toRepair.reserve(batch.size());
            for (const auto& doc : batch) {
                if (!scan.checkStride(totalScanned, result, totalScanned)) {
                    metaFacade.flush();
                    return false;
                }
                ++totalScanned;
                if (shouldRedetectMime(doc)) {
                    const auto detectedMime = bestEffortMimeForDocument(doc, store);
                    if (!detectedMime.empty() && detectedMime != doc.mimeType) {
                        toRepair.push_back({doc, detectedMime});
                        ++totalCandidates;
                    }
                }
                if (totalScanned % kProgressStride == 0) {
                    scan.emitProgress(result, totalScanned, 0, "Scanning documents");
                }
            }

            if (dryRun) {
                result.skipped += toRepair.size();
            } else {
                std::size_t repairedInBatch = 0;
                for (auto& [doc, mimeType] : toRepair) {
                    if (!scan.checkStride(repairedInBatch, result, totalScanned)) {
                        metaFacade.flush();
                        return false;
                    }
                    ++repairedInBatch;
                    const int64_t id = doc.id;
                    const bool oldWasText = detector.isTextMimeType(doc.mimeType);
                    const bool newIsText = detector.isTextMimeType(mimeType);
                    doc.mimeType = std::move(mimeType);

                    metadata::MetadataOpScope opScope("repair_mime_update");
                    if (meta->updateDocument(doc)) {
                        if (oldWasText && !newIsText) {
                            (void)meta->deleteContent(id);
                            (void)meta->removeFromIndex(id);
                            // The vectors embed the text just cleared; left behind, vector search
                            // keeps returning a document that has no text.
                            if (vectorDb && !vectorDb->deleteVectorsByDocument(doc.sha256Hash)) {
                                spdlog::warn("RepairService: MIME repair could not delete vectors "
                                             "of {}",
                                             doc.sha256Hash);
                            }
                            metaFacade.updateExtractionStatus(
                                id, false, metadata::ExtractionStatus::Pending,
                                "MIME repaired; stale text content cleared");
                        }
                        result.succeeded++;
                    } else {
                        result.failed++;
                    }
                    if ((result.succeeded + result.failed) % kProgressStride == 0) {
                        scan.emitProgress(result, totalScanned, 0, "Repairing MIME types");
                    }
                }
            }

            scan.emitProgress(result, totalScanned, 0, "Processed batch");
            return true;
        });
    if (pageStatus == PageScanStatus::QueryError) {
        result.message = "Failed to query: " + scan.queryError();
        metaFacade.flush();
        return result;
    }
    if (pageStatus == PageScanStatus::Halted) {
        result.processed = totalScanned;
        metaFacade.flush();
        return result;
    }

    result.processed = totalScanned;

    if (totalCandidates == 0) {
        result.message = "All documents have valid MIME types";
    } else if (dryRun) {
        result.message = "Would repair " + std::to_string(result.skipped) + " MIME types";
    } else {
        result.message = "Repaired " + std::to_string(result.succeeded) + " MIME types";
    }
    metaFacade.flush();
    return result;
}

RepairOperationResult RepairService::repairDownloads(bool dryRun, bool verbose,
                                                     const ProgressFn& progress,
                                                     RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "downloads";

    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!meta) {
        result.failed = 1;
        result.message = "Metadata not available";
        return result;
    }

    GovernedCorpusScan scan("downloads", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    const auto downloadOpts = metadata::buildQueryOptionsForSqlLikePattern("%://%");
    auto is_url = [](const std::string& s) { return s.find("://") != std::string::npos; };
    auto extract_host = [](const std::string& url) -> std::string {
        auto p = url.find("://");
        if (p == std::string::npos)
            return {};
        auto rest = url.substr(p + 3);
        auto slash = rest.find('/');
        return (slash == std::string::npos) ? rest : rest.substr(0, slash);
    };
    auto extract_scheme = [](const std::string& url) -> std::string {
        auto p = url.find("://");
        return (p == std::string::npos) ? std::string{} : url.substr(0, p);
    };
    auto filename_from_url = [](std::string url) -> std::string {
        auto lastSlash = url.find_last_of('/');
        if (lastSlash != std::string::npos)
            url = url.substr(lastSlash + 1);
        auto q = url.find('?');
        if (q != std::string::npos)
            url = url.substr(0, q);
        if (url.empty())
            url = "downloaded_file";
        return url;
    };

    constexpr int kDownloadBatchSize = 5000;
    std::size_t scanned = 0;
    const auto pageStatus = scan.forEachDocumentPage(
        *meta, downloadOpts, kDownloadBatchSize, result,
        [&](std::vector<metadata::DocumentInfo>& batch) {
            for (auto& doc : batch) {
                if (!scan.checkStride(scanned, result)) {
                    return false;
                }
                ++scanned;
                std::string sourceUrl;
                if (is_url(doc.filePath))
                    sourceUrl = doc.filePath;
                if (sourceUrl.empty())
                    continue;
                // Already repaired: the URL stays the path, so source_url marks a finished
                // document.
                if (auto prior = meta->getMetadata(doc.id, "source_url"); prior && prior.value())
                    continue;

                result.processed++;
                if (dryRun) {
                    result.skipped++;
                    continue;
                }

                std::string filename = filename_from_url(sourceUrl);
                std::string ext;
                auto dotPos = filename.rfind('.');
                if (dotPos != std::string::npos)
                    ext = filename.substr(dotPos);
                // Keep the URL as the path: it is unique and its path-derived columns stay valid.
                // A bare file name would collide across URLs (two report.pdf downloads).
                doc.fileName = std::move(filename);
                doc.fileExtension = std::move(ext);

                {
                    metadata::MetadataOpScope opScope("repair_download_url_update");
                    auto up = meta->updateDocument(doc);
                    if (!up && (up.error().code == ErrorCode::DatabaseError ||
                                up.error().code == ErrorCode::Timeout)) {
                        std::this_thread::sleep_for(std::chrono::milliseconds(10));
                        up = meta->updateDocument(doc);
                    }
                    if (!up) {
                        spdlog::warn("RepairService: failed to update download doc {}: {}",
                                     sourceUrl, up.error().message);
                        result.failed++;
                        continue;
                    }
                }
                // Path-aware listings read the name from the live location, not the documents row.
                if (auto named = meta->setDocumentPathName(doc.id, doc.filePath, doc.fileName,
                                                           doc.fileExtension);
                    !named) {
                    spdlog::debug("RepairService: failed to rename download location {}: {}",
                                  sourceUrl, named.error().message);
                    result.failed++;
                    continue;
                }

                // Path-aware tag filters read location metadata, so the tags go there too.
                const auto host = extract_host(sourceUrl);
                const auto scheme = extract_scheme(sourceUrl);
                std::vector<std::pair<std::string, std::optional<std::string>>> pathChanges{
                    {"source_url", sourceUrl}, {"tag:downloaded", std::string("downloaded")}};
                if (!host.empty())
                    pathChanges.emplace_back("tag:host:" + host, "host:" + host);
                if (!scheme.empty())
                    pathChanges.emplace_back("tag:scheme:" + scheme, "scheme:" + scheme);
                if (auto mirrored = meta->applyDocumentPathMetadata(doc.id, pathChanges);
                    !mirrored) {
                    spdlog::debug("RepairService: failed to mirror download tags for {}: {}",
                                  sourceUrl, mirrored.error().message);
                    result.failed++;
                    continue;
                }

                // source_url marks the document repaired, so write all tags + source_url
                // synchronously and verify persistence before counting success.
                std::vector<std::tuple<int64_t, std::string, metadata::MetadataValue>> batchEntries;
                batchEntries.emplace_back(doc.id, "tag:downloaded",
                                          metadata::MetadataValue("downloaded"));
                if (!host.empty()) {
                    batchEntries.emplace_back(doc.id, "tag:host:" + host,
                                              metadata::MetadataValue("host:" + host));
                }
                if (!scheme.empty()) {
                    batchEntries.emplace_back(doc.id, "tag:scheme:" + scheme,
                                              metadata::MetadataValue("scheme:" + scheme));
                }
                batchEntries.emplace_back(doc.id, "source_url", metadata::MetadataValue(sourceUrl));
                if (auto batchRes = meta->setMetadataBatch(batchEntries); !batchRes) {
                    spdlog::debug("RepairService: failed to persist download metadata for {}: {}",
                                  sourceUrl, batchRes.error().message);
                    result.failed++;
                } else {
                    result.succeeded++;
                }
            }
            return true;
        });
    if (pageStatus == PageScanStatus::QueryError) {
        result.failed = 1;
        result.message = "Failed to query";
        return result;
    }
    if (pageStatus == PageScanStatus::Halted) {
        return result;
    }

    result.message = "Updated " + std::to_string(result.succeeded) + " download documents";
    return result;
}

RepairOperationResult RepairService::applySemanticDedupe(const RepairRequest& req,
                                                         const ProgressFn& progress,
                                                         RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "dedupe";
    governance.foreground = governance.foreground || req.foreground;

    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!meta) {
        result.failed = 1;
        result.message = "Metadata not available";
        return result;
    }

    GovernedCorpusScan scan("dedupe", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    auto groupsResult = meta->listSemanticDuplicateGroups(1000);
    if (!groupsResult) {
        result.failed = 1;
        result.message =
            "Failed to load semantic duplicate groups: " + groupsResult.error().message;
        return result;
    }

    std::vector<metadata::SemanticDuplicateGroup> groups;
    groups.reserve(groupsResult.value().size());
    for (const auto& group : groupsResult.value()) {
        if (group.status == "suggested") {
            groups.push_back(group);
        }
    }

    result.processed = groups.size();
    if (groups.empty()) {
        result.message = "No semantic duplicate suggestions to apply";
        return result;
    }

    std::vector<int64_t> canonicalIds;
    canonicalIds.reserve(groups.size());
    for (const auto& group : groups) {
        if (group.canonicalDocumentId.has_value()) {
            canonicalIds.push_back(*group.canonicalDocumentId);
        }
    }

    auto detailsResult = meta->getSemanticDuplicateGroupsForDocuments(canonicalIds);
    if (!detailsResult) {
        result.failed = 1;
        result.message =
            "Failed to load semantic duplicate members: " + detailsResult.error().message;
        return result;
    }

    for (size_t i = 0; i < groups.size(); ++i) {
        if (i > 0 && !scan.checkContinue(result, i)) {
            return result;
        }
        const auto& group = groups[i];
        if (!group.canonicalDocumentId.has_value()) {
            result.failed++;
            continue;
        }

        auto detailIt = detailsResult.value().find(*group.canonicalDocumentId);
        if (detailIt == detailsResult.value().end()) {
            result.failed++;
            continue;
        }

        std::vector<int64_t> toDelete;
        for (const auto& member : detailIt->second.members) {
            if (member.role != "canonical") {
                toDelete.push_back(member.documentId);
            }
        }

        if (req.dryRun) {
            result.skipped += toDelete.size();
        } else {
            metadata::MetadataOpScope opScope("repair_dedupe_delete");
            bool groupDeleteFailed = false;
            if (!toDelete.empty()) {
                auto batchDelete = meta->deleteDocumentsBatch(toDelete);
                if (batchDelete) {
                    result.succeeded += batchDelete.value();
                    if (batchDelete.value() < toDelete.size()) {
                        result.failed += (toDelete.size() - batchDelete.value());
                        groupDeleteFailed = true;
                    }
                } else {
                    for (int64_t docId : toDelete) {
                        auto del = meta->deleteDocument(docId);
                        if (del)
                            result.succeeded++;
                        else {
                            result.failed++;
                            groupDeleteFailed = true;
                        }
                    }
                }
            }

            if (!groupDeleteFailed) {
                auto statusResult =
                    meta->updateSemanticDuplicateGroupStatus(group.groupKey, "applied");
                if (!statusResult) {
                    result.failed++;
                }
            }
        }

        scan.emitProgress(result, i + 1, groups.size(),
                          req.dryRun ? "Previewing semantic duplicate removals"
                                     : "Removing semantic duplicates");
    }

    if (req.dryRun) {
        result.message =
            "Would remove " + std::to_string(result.skipped) + " semantic duplicate documents";
    } else {
        result.message =
            "Removed " + std::to_string(result.succeeded) + " semantic duplicate documents";
    }
    return result;
}

RepairOperationResult RepairService::rebuildPathTree(bool dryRun, const ProgressFn& progress,
                                                     std::atomic<bool>* cancelRequested,
                                                     RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "path_tree";
    if (!governance.cancelRequested) {
        governance.cancelRequested = cancelRequested;
    }

    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!meta) {
        result.message = "Metadata not available";
        return result;
    }

    GovernedCorpusScan scan("path_tree", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    auto concreteRepo = std::dynamic_pointer_cast<metadata::MetadataRepository>(meta);
    if (!concreteRepo) {
        result.message = "Could not get concrete MetadataRepository";
        return result;
    }

    if (dryRun) {
        auto countResult = concreteRepo->countDocsMissingPathTree();
        if (!countResult) {
            result.message = "Failed to count missing path tree entries";
            return result;
        }
        uint64_t missing = countResult.value();
        result.processed = missing;
        result.skipped = missing;
        result.message = "Would rebuild " + std::to_string(missing) + " path tree entries";
        return result;
    }

    // The background batch cannot start while this request holds the repair gate; the lock
    // lets stop() wait for this pass.
    std::lock_guard<std::timed_mutex> exclusive(pathTreeRepairMutex_);

    // The on-demand repair runs a full pass; only the background pass works in slices.
    metadata::PathTreeRepairOptions options;
    options.shouldContinue = [&]() { return scan.shouldContinueRaw(); };
    options.shouldAbort = [&]() { return !scan.shouldContinueRaw(); };
    const auto stats = metadata::repairMissingPathTree(
        *concreteRepo, options, [&progress](const metadata::PathTreeRepairStats& running) {
            emitRepairProgress(progress, "path_tree", "repairing", running.documentsScanned, 0,
                               running.nodesCreated, running.errors, 0, "Rebuilding path tree");
        });
    if (state_ && stats.nodesCreated > 0) {
        state_->stats.repairPathTreeRepaired.fetch_add(stats.nodesCreated,
                                                       std::memory_order_relaxed);
    }
    spdlog::info("Path tree repair: scanned={} missing={} created={} errors={} finished={}",
                 stats.documentsScanned, stats.documentsMissing, stats.nodesCreated, stats.errors,
                 stats.finished);

    result.processed = stats.documentsMissing;
    result.succeeded = stats.nodesCreated;
    result.failed = stats.errors;
    std::string message = "Created " + std::to_string(stats.nodesCreated) + " path tree entries";
    if (stats.error) {
        // Committed batches stay committed; report them alongside the failure.
        result.failed += 1;
        message += "; path tree repair failed after " + std::to_string(stats.documentsScanned) +
                   " documents: " + stats.error->message;
    } else if (!stats.finished) {
        result.failed = std::max<uint64_t>(result.failed, 1);
        if (scan.haltReason()) {
            message += "; " + *scan.haltReason();
        } else {
            message += "; canceled after " + std::to_string(stats.documentsScanned) + " documents";
        }
    }
    result.message = std::move(message);
    return result;
}

RepairOperationResult RepairService::repairKnowledgeGraph(const RepairRequest& req,
                                                          const ProgressFn& progress,
                                                          std::atomic<bool>* cancelRequested,
                                                          RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "graph";
    governance.foreground = governance.foreground || req.foreground;
    if (!governance.cancelRequested) {
        governance.cancelRequested = cancelRequested;
    }

    auto graphComponent = ctx_.getGraphComponent ? ctx_.getGraphComponent() : nullptr;
    auto kgStore = ctx_.getKgStore ? ctx_.getKgStore() : nullptr;
    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!graphComponent || !kgStore || !meta) {
        result.message = "Knowledge graph components not available";
        return result;
    }

    GovernedCorpusScan scan("graph", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    auto graphProgress = [&progress](uint64_t processed, uint64_t total,
                                     const GraphComponent::RepairStats& snap) {
        if (!progress)
            return;
        RepairEvent ev;
        ev.phase = "repairing";
        ev.operation = "graph";
        ev.processed = processed;
        ev.total = total;
        ev.succeeded = snap.nodesCreated + snap.nodesUpdated + snap.edgesCreated;
        ev.failed = snap.errors;
        ev.message = "graph repair scanning";
        progress(ev);
    };
    auto repairRes = graphComponent->repairGraph(req.dryRun, graphProgress, cancelRequested);
    if (!repairRes) {
        result.failed = 1;
        result.message = "Graph repair failed: " + repairRes.error().message;
        return result;
    }

    const auto& stats = repairRes.value();
    const auto graphOps = stats.nodesCreated + stats.nodesUpdated + stats.edgesCreated;
    result.processed += graphOps;
    if (req.dryRun) {
        result.skipped += graphOps;
    } else {
        result.succeeded += graphOps;
    }
    result.failed += stats.errors;
    for (const auto& issue : stats.issues) {
        spdlog::warn("[RepairService] graph repair issue: {}", issue);
    }

    if (cancelRequested && cancelRequested->load(std::memory_order_relaxed)) {
        result.message = "Graph repair canceled before orphan cleanup";
        return result;
    }

    auto cleanup = cleanOrphanedKgEntries(req.dryRun, req.verbose, progress);
    result.processed += cleanup.nodesScanned;
    result.succeeded += cleanup.nodesDeleted + cleanup.edgesDeleted + cleanup.docEntitiesDeleted;
    result.skipped += cleanup.skipped;
    result.failed += cleanup.errors;
    for (const auto& issue : cleanup.issues) {
        spdlog::warn("[RepairService] graph cleanup issue: {}", issue);
    }

    std::string message = "Rebuilt graph nodes/edges (nodes=" + std::to_string(stats.nodesCreated) +
                          ", edges=" + std::to_string(stats.edgesCreated) + ")";
    if (cleanup.nodesDeleted > 0 || cleanup.edgesDeleted > 0 || cleanup.docEntitiesDeleted > 0) {
        message += "; cleaned orphans (nodes=" + std::to_string(cleanup.nodesDeleted) +
                   ", edges=" + std::to_string(cleanup.edgesDeleted) +
                   ", doc_entities=" + std::to_string(cleanup.docEntitiesDeleted) + ")";
    }
    // Surface the graph repair summaries (reconciliation counts, orphaned-node removal, skips)
    // to the caller — previously these were only logged, so the CLI showed none of them.
    for (const auto& issue : stats.issues) {
        message += "; " + issue;
    }
    if (req.dryRun) {
        message += " (dry-run: changes were not committed)";
    }
    result.message = std::move(message);
    return result;
}

RepairOperationResult RepairService::rebuildTopologyArtifacts(const RepairRequest& req,
                                                              const ProgressFn& progress) {
    (void)progress;

    RepairOperationResult result;
    result.operation = "topology";

    if (!ctx_.rebuildTopologyArtifacts) {
        result.failed = 1;
        result.message = "Topology rebuild callback unavailable";
        return result;
    }

    auto rebuildResult = ctx_.rebuildTopologyArtifacts(
        req.dryRun ? std::string{"repair.topology.dry_run"} : std::string{"repair.topology"},
        req.dryRun, {});
    if (!rebuildResult) {
        result.failed = 1;
        result.message = "Topology rebuild failed: " + rebuildResult.error().message;
        return result;
    }

    const auto& stats = rebuildResult.value();
    result.processed = stats.documentsProcessed;
    if (stats.skipped || req.dryRun) {
        result.skipped = stats.documentsProcessed;
    } else {
        result.succeeded = stats.documentsProcessed;
    }

    std::string message = (stats.skipped || req.dryRun) ? "Topology rebuild analyzed "
                                                        : "Topology rebuild stored artifacts for ";
    message += std::to_string(stats.documentsProcessed) +
               " docs (clusters=" + std::to_string(stats.clustersBuilt) +
               ", memberships=" + std::to_string(stats.membershipsBuilt) + ")";
    if (!stats.snapshotId.empty()) {
        message += ", snapshot=" + stats.snapshotId;
    }
    if (stats.documentsMissingEmbeddings > 0 || stats.documentsMissingGraphNodes > 0) {
        message += " [missing_embeddings=" + std::to_string(stats.documentsMissingEmbeddings) +
                   ", missing_graph_nodes=" + std::to_string(stats.documentsMissingGraphNodes) +
                   "]";
    }
    if (!stats.issues.empty()) {
        message += ": " + stats.issues.front();
    }
    result.message = std::move(message);
    return result;
}

RepairService::KgCleanupStats RepairService::cleanOrphanedKgEntries(bool dryRun, bool verbose,
                                                                    const ProgressFn& progress) {
    (void)verbose;
    KgCleanupStats stats;
    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    auto kgStore = ctx_.getKgStore ? ctx_.getKgStore() : nullptr;
    if (!meta || !kgStore) {
        stats.errors = 1;
        stats.issues.push_back("Metadata or KG store unavailable");
        return stats;
    }

    auto emitProgress = [&](const std::string& message) {
        if (!progress)
            return;
        RepairEvent ev;
        ev.phase = "repairing";
        ev.operation = "graph";
        ev.processed = stats.nodesScanned;
        ev.succeeded = stats.nodesDeleted + stats.edgesDeleted + stats.docEntitiesDeleted;
        ev.failed = stats.errors;
        ev.skipped = stats.skipped;
        ev.message = message;
        progress(ev);
    };

    auto scanType = [&](const std::string& type, const std::string& prefix, bool deleteByHash) {
        constexpr std::size_t kBatchSize = 500;
        std::size_t offset = 0;
        std::unique_ptr<WriteBatch> orphanDeleteBatch;
        {
            auto* coord = ctx_.getWriteCoordinator ? ctx_.getWriteCoordinator() : nullptr;
            if (coord) {
                orphanDeleteBatch = std::make_unique<WriteBatch>();
                orphanDeleteBatch->source = "RepairService::orphanKgNodeDelete";
            }
        }
        while (true) {
            auto nodesRes = kgStore->findNodesByType(type, kBatchSize, offset);
            if (!nodesRes) {
                ++stats.errors;
                stats.issues.push_back("findNodesByType(" + type +
                                       ") failed: " + nodesRes.error().message);
                break;
            }

            const auto& nodes = nodesRes.value();
            if (nodes.empty())
                break;

            std::vector<std::string> pageHashes;
            pageHashes.reserve(nodes.size());
            for (const auto& node : nodes) {
                if (node.nodeKey.compare(0, prefix.size(), prefix) == 0 &&
                    node.nodeKey.size() > prefix.size()) {
                    pageHashes.push_back(node.nodeKey.substr(prefix.size()));
                }
            }
            auto pageDocsRes = meta->batchGetDocumentsByHash(pageHashes);
            const auto* pageDocsByHash = pageDocsRes ? &pageDocsRes.value() : nullptr;

            std::size_t deletedNodesInBatch = 0;
            for (const auto& node : nodes) {
                ++stats.nodesScanned;
                if (node.nodeKey.compare(0, prefix.size(), prefix) != 0)
                    continue;

                std::string hash = node.nodeKey.substr(prefix.size());
                if (hash.empty())
                    continue;

                bool exists = false;
                if (pageDocsByHash != nullptr) {
                    exists = pageDocsByHash->contains(hash);
                } else {
                    auto docRes = meta->getDocumentByHash(hash);
                    if (!docRes) {
                        ++stats.errors;
                        stats.issues.push_back("getDocumentByHash failed for " + hash + ": " +
                                               docRes.error().message);
                        continue;
                    }
                    exists = docRes.value().has_value();
                }
                if (!exists) {
                    ++stats.orphanNodes;
                    if (dryRun) {
                        ++stats.skipped;
                        continue;
                    }
                    if (orphanDeleteBatch) {
                        if (deleteByHash) {
                            orphanDeleteBatch->ops.emplace_back(DeleteNodesForDocumentHashOp{hash});
                        } else {
                            orphanDeleteBatch->ops.emplace_back(DeleteNodeByIdOp{node.id});
                        }
                    } else {
                        auto* coord =
                            ctx_.getWriteCoordinator ? ctx_.getWriteCoordinator() : nullptr;
                        if (!coord) {
                            ++stats.errors;
                            stats.issues.push_back(
                                "WriteCoordinator unavailable for orphan KG node delete");
                            continue;
                        }
                        auto wb = std::make_unique<WriteBatch>();
                        wb->source = "RepairService::orphanKgNodeDelete";
                        if (deleteByHash) {
                            wb->ops.emplace_back(DeleteNodesForDocumentHashOp{hash});
                        } else {
                            wb->ops.emplace_back(DeleteNodeByIdOp{node.id});
                        }
                        coord->enqueue(std::move(wb));
                        auto flushRes = coord->flush();
                        if (!flushRes) {
                            ++stats.errors;
                            stats.issues.push_back("orphan KG node delete flush failed for " +
                                                   node.nodeKey + ": " + flushRes.error().message);
                            continue;
                        }
                    }
                    if (!orphanDeleteBatch) {
                        ++stats.nodesDeleted;
                    }
                    ++deletedNodesInBatch;
                }

                if (stats.nodesScanned % 200 == 0) {
                    emitProgress("Scanned " + std::to_string(stats.nodesScanned) +
                                 " KG nodes (orphans=" + std::to_string(stats.orphanNodes) + ")");
                }
            }

            if (nodes.size() < kBatchSize)
                break;

            // Advance by remaining non-deleted rows when deletes happened inline; batched deletes
            // are applied after the scan so advance by the full page size.
            offset += (!dryRun && !orphanDeleteBatch) ? (nodes.size() - deletedNodesInBatch)
                                                      : nodes.size();
        }

        // Flush accumulated orphan node deletes as a single batch.
        if (orphanDeleteBatch && !orphanDeleteBatch->ops.empty()) {
            const std::size_t pendingDeletes = orphanDeleteBatch->ops.size();
            auto* coord = ctx_.getWriteCoordinator ? ctx_.getWriteCoordinator() : nullptr;
            if (coord) {
                coord->enqueue(std::move(orphanDeleteBatch));
                auto flushRes = coord->flush();
                if (!flushRes) {
                    ++stats.errors;
                    stats.issues.push_back("orphan KG node delete batch flush failed: " +
                                           flushRes.error().message);
                } else {
                    stats.nodesDeleted += pendingDeletes;
                }
            } else {
                ++stats.errors;
                stats.issues.push_back(
                    "orphan KG node delete batch skipped: WriteCoordinator unavailable");
            }
        }
    };

    scanType("document", "doc:", true);
    scanType("blob", "blob:", false);

    if (!dryRun) {
        auto* coord = ctx_.getWriteCoordinator ? ctx_.getWriteCoordinator() : nullptr;
        if (!coord) {
            ++stats.errors;
            stats.issues.push_back(
                "WriteCoordinator unavailable for orphan edge/doc_entities cleanup");
        } else {
            const auto before = coord->getStats();
            auto wb = std::make_unique<WriteBatch>();
            wb->source = "RepairService::kgOrphanCleanup";
            wb->ops.emplace_back(DeleteOrphanedEdgesOp{});
            wb->ops.emplace_back(DeleteOrphanedDocEntitiesOp{});
            coord->enqueue(std::move(wb));
            auto flushRes = coord->flush();
            if (!flushRes) {
                ++stats.errors;
                stats.issues.push_back("orphan edge/doc_entities cleanup flush failed: " +
                                       flushRes.error().message);
            } else {
                // flush() drains the queue, so the coordinator stats now reflect this batch.
                const auto after = coord->getStats();
                if (after.edgesDeleted >= before.edgesDeleted)
                    stats.edgesDeleted += after.edgesDeleted - before.edgesDeleted;
                if (after.docEntitiesDeleted >= before.docEntitiesDeleted)
                    stats.docEntitiesDeleted +=
                        after.docEntitiesDeleted - before.docEntitiesDeleted;
            }
        }
    } else {
        emitProgress("Dry-run: skipped orphan edge/doc_entities cleanup");
    }

    if (stats.edgesDeleted > 0 || stats.docEntitiesDeleted > 0) {
        emitProgress("Cleaned orphan edges=" + std::to_string(stats.edgesDeleted) +
                     ", stale doc_entities=" + std::to_string(stats.docEntitiesDeleted));
    }

    return stats;
}

RepairOperationResult RepairService::cleanOrphanedChunks(bool dryRun, bool verbose,
                                                         const ProgressFn& progress,
                                                         std::chrono::seconds minAge,
                                                         RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "chunks";

    namespace fs = std::filesystem;
    fs::path refsDbPath = cfg_.dataDir / "storage" / "refs.db";
    fs::path objectsPath = cfg_.dataDir / "storage" / "objects";
    const auto scanStartTime = fs::file_time_type::clock::now();

    const auto contentStore = ctx_.getContentStore ? ctx_.getContentStore() : nullptr;
    const auto storage = contentStore ? contentStore->getStorageEngine() : nullptr;

    if (!fs::exists(refsDbPath) || (!storage && !fs::exists(objectsPath))) {
        result.message = "No refs.db or objects directory found";
        return result;
    }

    // Fail closed if packed storage segments (.ypk) exist and we have no pack-capable live
    // IStorageEngine: loose-only scanning would miss manifests stored inside pack segments and
    // could delete live loose chunks referenced only by packed manifests.
    const fs::path packsDir = cfg_.dataDir / "storage" / "packs";
    auto latestPackSegmentMtime = [&packsDir]() -> std::optional<fs::file_time_type> {
        std::error_code packEc;
        std::optional<fs::file_time_type> latest;
        if (fs::exists(packsDir, packEc) && fs::is_directory(packsDir, packEc)) {
            for (const auto& entry : fs::directory_iterator(packsDir, packEc)) {
                if (entry.is_regular_file(packEc) && entry.path().extension() == ".ypk") {
                    std::error_code mEc;
                    const auto mt = entry.last_write_time(mEc);
                    if (!mEc && (!latest || mt > *latest)) {
                        latest = mt;
                    }
                }
            }
        }
        return latest;
    };
    if (!storage || !storage->supportsPackedSegments()) {
        if (latestPackSegmentMtime().has_value()) {
            result.skipped = 1;
            result.message = "Skipped: packed storage segments (.ypk) present without "
                             "pack-capable storage engine; loose-only chunk cleanup disabled";
            spdlog::info("RepairService: {}", result.message);
            return result;
        }
    }

    GovernedCorpusScan scan("chunks", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    sqlite3* db = nullptr;
    if (sqlite3_open(refsDbPath.string().c_str(), &db) != SQLITE_OK) {
        if (db) {
            sqlite3_close(db);
        }
        result.failed = 1;
        result.message = "Failed to open refs.db";
        return result;
    }
    sqlite3_busy_timeout(db, 5000);

    // Get referenced hashes. A failed query leaves the set incomplete, and everything outside it
    // would look orphaned: refuse to delete anything.
    std::set<std::string> referencedHashes;
    {
        sqlite3_stmt* stmt = nullptr;
        const char* sql = "SELECT block_hash FROM block_references WHERE ref_count > 0";
        int rc = sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr);
        if (rc == SQLITE_OK) {
            while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
                const char* hash = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0));
                if (hash)
                    referencedHashes.insert(hash);
            }
            sqlite3_finalize(stmt);
        }
        if (rc != SQLITE_DONE) {
            sqlite3_close(db);
            result.failed = 1;
            result.message = "Refused: could not read block references from refs.db; no chunks "
                             "deleted";
            return result;
        }
    }

    emitRepairProgress(progress, "chunks", "repairing", 0, 0, 0, 0, 0,
                       "Loaded " + std::to_string(referencedHashes.size()) +
                           " referenced hashes, scanning manifests...");

    // Every manifest is a reference to its chunks (and to the whole-file object), even when
    // refs.db has drifted. When a live IStorageEngine is available, enumerate all keys (packed +
    // loose manifests & objects) through it; otherwise fall back to loose filesystem walks.
    std::size_t manifestsRead = 0;
    std::size_t manifestFailures = 0;
    std::vector<std::string> engineObjectKeys;
    std::unordered_set<std::string> seenManifestKeys;

    auto decodeManifestViaEngine = [&](manifest::ManifestManager& manifests,
                                       const std::string& key) -> Result<manifest::Manifest> {
        auto rawRes = storage->retrieve(key);
        if (!rawRes) {
            return rawRes.error();
        }
        auto decoded = yams::storage::bytesForContentHash(rawRes.value());
        if (!decoded) {
            return decoded.error();
        }
        auto parsed = manifests.deserialize(decoded.value());
        if (!parsed || !parsed.value().isValid()) {
            return Error{ErrorCode::CorruptedData, "Invalid manifest " + key};
        }
        return parsed;
    };

    if (storage) {
        auto keysRes = storage->list();
        if (!keysRes) {
            sqlite3_close(db);
            result.failed = 1;
            result.message = "Refused: could not list storage keys (" + keysRes.error().message +
                             "); no chunks deleted";
            return result;
        }
        manifest::ManifestManager manifests(manifest::ManifestManager::Config{});
        for (auto& key : keysRes.value()) {
            if (key.size() > 9 && key.ends_with(".manifest")) {
                seenManifestKeys.insert(key);
                auto parsed = decodeManifestViaEngine(manifests, key);
                if (!parsed) {
                    ++manifestFailures;
                    spdlog::warn("[RepairService] chunks: cannot read manifest {}: {}", key,
                                 parsed.error().message);
                    continue;
                }
                ++manifestsRead;
                referencedHashes.insert(parsed.value().fileHash);
                for (const auto& chunk : parsed.value().chunks) {
                    referencedHashes.insert(chunk.hash);
                }
            } else if (yams::common::isSha256Hex(key)) {
                engineObjectKeys.push_back(std::move(key));
            }
        }
    } else {
        manifest::ManifestManager manifests(manifest::ManifestManager::Config{});
        const auto collect = [&](const fs::path& root) {
            std::error_code ec;
            if (!fs::exists(root, ec))
                return;
            for (fs::recursive_directory_iterator it(root, ec), endIt; !ec && it != endIt;
                 it.increment(ec)) {
                if (!it->is_regular_file(ec) || it->path().extension() != ".manifest")
                    continue;
                auto parsed = decodeManifestFile(manifests, it->path());
                if (!parsed) {
                    ++manifestFailures;
                    spdlog::warn("[RepairService] chunks: cannot read manifest {}: {}",
                                 it->path().string(), parsed.error().message);
                    continue;
                }
                ++manifestsRead;
                referencedHashes.insert(parsed.value().fileHash);
                for (const auto& chunk : parsed.value().chunks)
                    referencedHashes.insert(chunk.hash);
            }
            if (ec)
                ++manifestFailures;
        };
        collect(cfg_.dataDir / "storage" / "manifests");
        collect(objectsPath);
    }
    if (manifestFailures > 0) {
        sqlite3_close(db);
        result.failed = manifestFailures;
        result.message = "Refused: " + std::to_string(manifestFailures) +
                         " manifest(s) could not be read; no chunks deleted";
        return result;
    }

    // Also include live document hashes from yams.db so unmanifested direct blobs (e.g.
    // storeBytes() <= 64 KiB) are never deleted even if refs.db has drifted. Fail closed if
    // yams.db exists and cannot be queried.
    {
        std::error_code metaEc;
        const fs::path metadataDbPath = cfg_.dataDir / "yams.db";
        const bool metaExists = fs::exists(metadataDbPath, metaEc);
        if (metaEc) {
            sqlite3_close(db);
            result.failed = 1;
            result.message =
                "Refused: could not stat yams.db (" + metaEc.message() + "); no chunks deleted";
            return result;
        }
        if (metaExists) {
            sqlite3* metaDb = nullptr;
            int mrc = sqlite3_open_v2(metadataDbPath.string().c_str(), &metaDb,
                                      SQLITE_OPEN_READONLY, nullptr);
            if (mrc != SQLITE_OK) {
                if (metaDb)
                    sqlite3_close(metaDb);
                sqlite3_close(db);
                result.failed = 1;
                result.message = "Refused: could not open yams.db to verify live document "
                                 "references; no chunks deleted";
                return result;
            }
            sqlite3_busy_timeout(metaDb, 5000);
            sqlite3_stmt* mstmt = nullptr;
            const char* msql = "SELECT sha256_hash FROM documents "
                               "WHERE sha256_hash IS NOT NULL AND sha256_hash != ''";
            mrc = sqlite3_prepare_v2(metaDb, msql, -1, &mstmt, nullptr);
            if (mrc == SQLITE_OK) {
                while ((mrc = sqlite3_step(mstmt)) == SQLITE_ROW) {
                    const char* hash = reinterpret_cast<const char*>(sqlite3_column_text(mstmt, 0));
                    if (hash)
                        referencedHashes.insert(hash);
                }
                sqlite3_finalize(mstmt);
            }
            sqlite3_close(metaDb);
            if (mrc != SQLITE_DONE) {
                sqlite3_close(db);
                result.failed = 1;
                result.message = "Refused: could not read live document hashes from yams.db; "
                                 "no chunks deleted";
                return result;
            }
        }
    }

    // Find orphaned chunks
    std::vector<std::pair<std::string, fs::path>> orphanedChunks;
    size_t dirsScanned = 0;
    const auto nowFileTime = fs::file_time_type::clock::now();

    // Conservative latest mtime across pack segments (used for minAge when an object lives in
    // .ypk).
    std::optional<fs::file_time_type> latestPackMtime;
    if (storage && minAge > std::chrono::seconds{0}) {
        latestPackMtime = latestPackSegmentMtime();
    }

    if (storage) {
        for (const auto& fullHash : engineObjectKeys) {
            if (referencedHashes.find(fullHash) != referencedHashes.end()) {
                continue;
            }
            fs::path loosePath;
            if (fullHash.size() > 2) {
                const fs::path candidate = objectsPath / fullHash.substr(0, 2) / fullHash.substr(2);
                std::error_code exEc;
                if (fs::exists(candidate, exEc) && !exEc) {
                    loosePath = candidate;
                }
            }
            if (minAge > std::chrono::seconds{0}) {
                if (!loosePath.empty()) {
                    std::error_code mtimeEc;
                    const auto mtime = fs::last_write_time(loosePath, mtimeEc);
                    if (mtimeEc || mtime + minAge > nowFileTime) {
                        result.skipped++;
                        continue;
                    }
                } else if (!latestPackMtime || *latestPackMtime + minAge > nowFileTime) {
                    result.skipped++;
                    continue;
                }
            }
            orphanedChunks.emplace_back(fullHash, std::move(loosePath));
        }
    } else if (fs::exists(objectsPath)) {
        for (const auto& dirEntry : fs::directory_iterator(objectsPath)) {
            if (!fs::is_directory(dirEntry))
                continue;
            ++dirsScanned;
            // Emit progress every 64 prefix dirs to keep the stream alive
            if (dirsScanned % 64 == 0) {
                emitRepairProgress(progress, "chunks", "repairing", 0, 0, 0, 0, 0,
                                   "Scanning directory " + std::to_string(dirsScanned) + "...");
            }
            std::string dirName = dirEntry.path().filename().string();
            for (const auto& fileEntry : fs::directory_iterator(dirEntry.path())) {
                if (!fs::is_regular_file(fileEntry))
                    continue;
                std::string fn = fileEntry.path().filename().string();
                if (fn.size() > 9 && fn.substr(fn.size() - 9) == ".manifest")
                    continue;
                std::string fullHash = dirName + fn;
                if (referencedHashes.find(fullHash) == referencedHashes.end()) {
                    if (minAge > std::chrono::seconds{0}) {
                        std::error_code mtimeEc;
                        const auto mtime = fileEntry.last_write_time(mtimeEc);
                        if (mtimeEc || mtime + minAge > nowFileTime) {
                            result.skipped++;
                            continue;
                        }
                    }
                    orphanedChunks.push_back({fullHash, fileEntry.path()});
                }
            }
        }
    }

    result.processed = orphanedChunks.size();

    if (orphanedChunks.empty()) {
        result.message = "No orphaned chunks";
        sqlite3_close(db);
        return result;
    }

    if (dryRun) {
        result.skipped += orphanedChunks.size();
        result.message = "Would delete " + std::to_string(orphanedChunks.size()) + " chunks";
        sqlite3_close(db);
        return result;
    }

    // Re-scan any manifest written or updated since the pass started so chunks referenced by a
    // concurrent ingest are never deleted.
    {
        manifest::ManifestManager manifests(manifest::ManifestManager::Config{});
        std::size_t refreshFailures = 0;
        if (storage) {
            auto keysRes = storage->list();
            if (!keysRes) {
                ++refreshFailures;
            } else {
                for (const auto& key : keysRes.value()) {
                    if (key.size() <= 9 || !key.ends_with(".manifest")) {
                        continue;
                    }
                    if (seenManifestKeys.find(key) != seenManifestKeys.end()) {
                        continue;
                    }
                    auto parsed = decodeManifestViaEngine(manifests, key);
                    if (!parsed) {
                        ++refreshFailures;
                        continue;
                    }
                    referencedHashes.insert(parsed.value().fileHash);
                    for (const auto& chunk : parsed.value().chunks) {
                        referencedHashes.insert(chunk.hash);
                    }
                }
            }
        } else {
            const auto refreshCutoff = scanStartTime - std::chrono::seconds{2};
            const auto refreshRecent = [&](const fs::path& root) {
                std::error_code ec;
                if (!fs::exists(root, ec))
                    return;
                for (fs::recursive_directory_iterator it(root, ec), endIt; !ec && it != endIt;
                     it.increment(ec)) {
                    if (!it->is_regular_file(ec) || it->path().extension() != ".manifest")
                        continue;
                    std::error_code mtimeEc;
                    const auto mtime = it->last_write_time(mtimeEc);
                    if (!mtimeEc && mtime < refreshCutoff) {
                        continue;
                    }
                    auto parsed = decodeManifestFile(manifests, it->path());
                    if (!parsed) {
                        ++refreshFailures;
                        continue;
                    }
                    referencedHashes.insert(parsed.value().fileHash);
                    for (const auto& chunk : parsed.value().chunks)
                        referencedHashes.insert(chunk.hash);
                }
                if (ec)
                    ++refreshFailures;
            };
            refreshRecent(cfg_.dataDir / "storage" / "manifests");
            refreshRecent(objectsPath);
        }
        if (refreshFailures > 0) {
            sqlite3_close(db);
            result.failed = refreshFailures;
            result.message = "Refused: " + std::to_string(refreshFailures) +
                             " recent manifest(s) could not be read; no chunks deleted";
            return result;
        }
    }

    sqlite3_stmt* recheckStmt = nullptr;
    const char* recheckSql = "SELECT ref_count FROM block_references WHERE block_hash = ?";
    if (sqlite3_prepare_v2(db, recheckSql, -1, &recheckStmt, nullptr) != SQLITE_OK) {
        sqlite3_close(db);
        result.failed = 1;
        result.message = "Refused: could not prepare refs.db recheck; no chunks deleted";
        return result;
    }

    sqlite3_stmt* delStmt = nullptr;
    const char* delSql = "DELETE FROM block_references WHERE block_hash = ? AND ref_count = 0";
    if (sqlite3_prepare_v2(db, delSql, -1, &delStmt, nullptr) != SQLITE_OK) {
        sqlite3_finalize(recheckStmt);
        sqlite3_close(db);
        result.failed = 1;
        result.message = "Refused: could not prepare refs.db prune; no chunks deleted";
        return result;
    }

    for (const auto& [hash, path] : orphanedChunks) {
        if (referencedHashes.find(hash) != referencedHashes.end()) {
            result.skipped++;
            continue;
        }
        // Serialize re-check, mtime check, unlink, and row prune under BEGIN IMMEDIATE so a
        // concurrent store() committing references on refs.db cannot resurrect this chunk
        // between our ref_count == 0 check and fs::remove(path).
        if (sqlite3_exec(db, "BEGIN IMMEDIATE", nullptr, nullptr, nullptr) != SQLITE_OK) {
            result.failed++;
            continue;
        }
        auto rollbackTxn = [&]() { (void)sqlite3_exec(db, "ROLLBACK", nullptr, nullptr, nullptr); };

        sqlite3_reset(recheckStmt);
        sqlite3_clear_bindings(recheckStmt);
        sqlite3_bind_text(recheckStmt, 1, hash.c_str(), static_cast<int>(hash.size()),
                          SQLITE_TRANSIENT);
        const int rc = sqlite3_step(recheckStmt);
        const bool stillReferenced = (rc == SQLITE_ROW && sqlite3_column_int64(recheckStmt, 0) > 0);
        sqlite3_reset(recheckStmt);

        if (stillReferenced) {
            rollbackTxn();
            result.skipped++;
            continue;
        }
        if (rc != SQLITE_ROW && rc != SQLITE_DONE) {
            rollbackTxn();
            result.failed++;
            continue;
        }

        if (minAge > std::chrono::seconds{0}) {
            if (!path.empty()) {
                std::error_code mtimeEc;
                const auto mtime = fs::last_write_time(path, mtimeEc);
                if (mtimeEc || mtime + minAge > fs::file_time_type::clock::now()) {
                    rollbackTxn();
                    result.skipped++;
                    continue;
                }
            } else {
                const auto packMtime = latestPackSegmentMtime();
                if (!packMtime || *packMtime + minAge > fs::file_time_type::clock::now()) {
                    rollbackTxn();
                    result.skipped++;
                    continue;
                }
            }
        }

        bool removed = false;
        if (storage) {
            auto rmRes = storage->remove(hash);
            removed = static_cast<bool>(rmRes) || rmRes.error().code == ErrorCode::ChunkNotFound;
        } else {
            try {
                fs::remove(path);
                removed = true;
            } catch (...) {
                removed = false;
            }
        }
        if (!removed) {
            rollbackTxn();
            result.failed++;
            continue;
        }

        sqlite3_reset(delStmt);
        sqlite3_clear_bindings(delStmt);
        sqlite3_bind_text(delStmt, 1, hash.c_str(), static_cast<int>(hash.size()),
                          SQLITE_TRANSIENT);
        (void)sqlite3_step(delStmt);
        sqlite3_reset(delStmt);

        if (sqlite3_exec(db, "COMMIT", nullptr, nullptr, nullptr) != SQLITE_OK) {
            rollbackTxn();
        }
        result.succeeded++;
    }
    sqlite3_finalize(delStmt);
    sqlite3_finalize(recheckStmt);

    sqlite3_close(db);
    result.message = "Deleted " + std::to_string(result.succeeded) + " chunks";
    return result;
}

RepairOperationResult RepairService::repairBlockReferences(bool dryRun, bool verbose,
                                                           const ProgressFn& progress,
                                                           std::atomic<bool>* cancelRequested,
                                                           RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "block_refs";
    if (!governance.cancelRequested) {
        governance.cancelRequested = cancelRequested;
    }

    namespace fs = std::filesystem;
    fs::path objectsPath = cfg_.dataDir / "storage" / "objects";
    fs::path refsDbPath = cfg_.dataDir / "storage" / "refs.db";

    const auto contentStore = ctx_.getContentStore ? ctx_.getContentStore() : nullptr;
    const auto storage = contentStore ? contentStore->getStorageEngine() : nullptr;

    if (!storage && !fs::exists(objectsPath)) {
        result.message = "No objects directory";
        return result;
    }

    // Fail closed if packed storage segments (.ypk) exist and no pack-capable live IStorageEngine
    // is attached.
    if (!storage || !storage->supportsPackedSegments()) {
        std::error_code packEc;
        const fs::path packsDir = cfg_.dataDir / "storage" / "packs";
        if (fs::exists(packsDir, packEc) && fs::is_directory(packsDir, packEc)) {
            for (const auto& entry : fs::directory_iterator(packsDir, packEc)) {
                if (entry.is_regular_file(packEc) && entry.path().extension() == ".ypk") {
                    result.skipped = 1;
                    result.message =
                        "Skipped: packed storage segments (.ypk) present without pack-capable "
                        "storage engine; loose-only block-ref repair disabled";
                    spdlog::info("RepairService: {}", result.message);
                    return result;
                }
            }
        }
    }

    GovernedCorpusScan scan(
        "block_refs", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    const bool refsMissing = !fs::exists(refsDbPath);
    if (refsMissing && dryRun) {
        result.skipped = 1;
        result.message = "refs.db missing; would rebuild from manifests and CAS objects";
        return result;
    }

    yams::storage::BlockRefsRepairOptions options;
    options.dryRun = dryRun;
    options.rebuildIfMissing = true;
    options.manifestsPath = cfg_.dataDir / "storage" / "manifests";
    options.metadataDbPath = cfg_.dataDir / "yams.db";
    options.storageEngine = storage.get();
    options.progress = [&progress](uint64_t processed, uint64_t total) {
        emitRepairProgress(progress, "block_refs", "repairing", processed, total, 0, 0, 0,
                           "Scanning block references");
    };
    options.shouldContinue = [&]() { return scan.shouldContinueRaw(); };

    auto repairResult = yams::storage::repairBlockReferences(objectsPath, refsDbPath, options);
    if (!repairResult && repairResult.error().code == ErrorCode::OperationCancelled) {
        result.message = repairResult.error().message;
        return result;
    }
    if (!repairResult) {
        result.message = "Block refs repair failed: " + repairResult.error().message;
        result.failed = 1;
        return result;
    }

    const auto& stats = repairResult.value();
    result.processed = stats.blocksScanned;
    result.succeeded = stats.blocksUpdated;
    result.skipped = stats.blocksSkipped;
    result.failed = stats.errors;
    if (stats.rebuilt) {
        result.message = "Rebuilt refs.db; scanned " + std::to_string(stats.blocksScanned) +
                         ", updated " + std::to_string(stats.blocksUpdated);
    } else {
        result.message = "Scanned " + std::to_string(stats.blocksScanned) + ", updated " +
                         std::to_string(stats.blocksUpdated);
    }
    return result;
}

RepairOperationResult RepairService::rebuildFts5Index(const RepairRequest& req,
                                                      const ProgressFn& progress,
                                                      std::atomic<bool>* cancelRequested,
                                                      RepairScanGovernance governance) {
    RepairOperationResult result;
    result.operation = "fts5";
    governance.foreground = governance.foreground || req.foreground;
    if (!governance.cancelRequested) {
        governance.cancelRequested = cancelRequested;
    }

    auto isCanceled = [&]() {
        return cancelRequested && cancelRequested->load(std::memory_order_relaxed);
    };

    const bool dryRun = req.dryRun;
    const bool force = req.force;

    auto store = ctx_.getContentStore ? ctx_.getContentStore() : nullptr;
    auto meta = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr;
    if (!store || !meta) {
        result.message = "Store or metadata not available";
        return result;
    }

    GovernedCorpusScan scan("fts5", [this] { return isShuttingDown(); }, governance, progress);
    if (!scan.admit(result)) {
        return result;
    }

    auto* wc = ctx_.getWriteCoordinator ? ctx_.getWriteCoordinator() : nullptr;
    MetadataWriteFacade metaFacade(wc, meta.get());

    auto customExtractors = ctx_.getContentExtractors
                                ? ctx_.getContentExtractors()
                                : std::vector<std::shared_ptr<extraction::IContentExtractor>>{};

    // Pre-load all FTS5 rowids so the incremental skip check below is O(1)
    // per document instead of one SQL round-trip each.
    std::unordered_set<int64_t> ftsRowIds;
    if (!force) {
        auto ftsResult = meta->getFts5IndexedRowIdSet();
        if (ftsResult)
            ftsRowIds = std::move(ftsResult.value());
    }

    const RepairBudget budget{std::max<std::size_t>(1, maxBatch_.load()),
                              std::chrono::milliseconds(250)};
    std::int64_t cursorDocumentId = 0;
    std::size_t docsSeen = 0;
    bool finished = false;

    // Cursor pagination avoids materializing the full corpus and gives the daemon
    // regular scheduling/progress boundaries during large FTS5 repairs.
    emitRepairProgress(
        progress, "fts5", "repairing", 0, 0, 0, 0, 0,
        "Rebuilding FTS5 index in slices (batch=" + std::to_string(budget.maxDocuments) + ")");

    while (!finished) {
        if (isCanceled()) {
            metaFacade.flush();
            result.message =
                "FTS5 rebuild canceled after scanning " + std::to_string(docsSeen) + " documents";
            return result;
        }
        if (docsSeen > 0 && !scan.checkContinue(result, docsSeen)) {
            metaFacade.flush();
            return result;
        }

        RepairSlice slice;
        slice.cursorDocumentId = cursorDocumentId;

        while (!slice.exhausted(budget)) {
            metadata::DocumentQueryOptions opts;
            opts.idGreaterThan = cursorDocumentId;
            opts.orderByIdAsc = true;
            const auto remaining = budget.maxDocuments > slice.processed
                                       ? budget.maxDocuments - slice.processed
                                       : std::size_t{1};
            opts.limit = static_cast<int>(std::min<std::size_t>(remaining, 1024));

            auto docs = meta->queryDocuments(opts);
            if (!docs) {
                result.message = "Failed to enumerate after document id " +
                                 std::to_string(cursorDocumentId) + ": " + docs.error().message;
                result.failed++;
                return result;
            }
            if (docs.value().empty()) {
                finished = true;
                break;
            }

            std::vector<int64_t> successDocIds;
            successDocIds.reserve(docs.value().size());
            for (const auto& d : docs.value()) {
                if (d.extractionStatus == metadata::ExtractionStatus::Success) {
                    successDocIds.push_back(d.id);
                }
            }
            auto hasContentBatchRes = meta->batchHasContent(successDocIds);
            const auto* hasContentSet = hasContentBatchRes ? &hasContentBatchRes.value() : nullptr;

            bool brokeEarly = false;
            for (const auto& d : docs.value()) {
                if (isCanceled()) {
                    result.message = "FTS5 rebuild canceled after scanning " +
                                     std::to_string(docsSeen) + " documents";
                    return result;
                }

                cursorDocumentId = std::max(cursorDocumentId, d.id);
                slice.cursorDocumentId = cursorDocumentId;
                ++slice.processed;
                ++docsSeen;
                ++result.processed;

                // Emit progress frequently so the streaming layer has events to send
                // (prevents client read timeouts during large rebuilds).
                if (docsSeen % 25 == 0) {
                    emitRepairProgress(progress, "fts5", "repairing", docsSeen, 0, result.succeeded,
                                       result.failed, result.skipped,
                                       "Rebuilding FTS5 index (scanned " +
                                           std::to_string(docsSeen) + ")");
                }

                auto extractionStatus = d.extractionStatus;
                bool successHasContent = false;
                if (extractionStatus == metadata::ExtractionStatus::Success) {
                    if (hasContentSet != nullptr) {
                        successHasContent = hasContentSet->contains(d.id);
                    } else {
                        auto contentRes = meta->getContent(d.id);
                        successHasContent = contentRes && contentRes.value().has_value();
                    }
                    if (!successHasContent) {
                        if (!dryRun) {
                            metaFacade.updateExtractionStatus(
                                d.id, false, metadata::ExtractionStatus::Pending,
                                "Missing content row; reset by repair");
                        }
                        extractionStatus = metadata::ExtractionStatus::Pending;
                    }
                }

                const std::string extension = normalizedRepairExtension(d);

                // Re-detect MIME for unhelpful or clearly wrong types.
                std::string effectiveMime = d.mimeType;
                if (shouldRedetectMime(d)) {
                    effectiveMime = bestEffortMimeForDocument(d, store);
                    if (!dryRun && effectiveMime != d.mimeType) {
                        auto updated = d;
                        updated.mimeType = effectiveMime;
                        metadata::MetadataOpScope opScope("repair_mime_update");
                        (void)meta->updateDocument(updated);
                    }
                }

                if (dryRun) {
                    result.skipped++;
                    continue;
                }

                // Incremental mode: skip documents that already have successful extraction
                // with a valid content row AND a matching FTS5 index entry. Use --force to
                // unconditionally rebuild everything.
                if (!force && extractionStatus == metadata::ExtractionStatus::Success &&
                    successHasContent && ftsRowIds.count(d.id)) {
                    result.skipped++;
                    continue;
                }

                try {
                    auto extractedOpt = yams::extraction::util::extractDocumentText(
                        store, d.sha256Hash, effectiveMime, extension, customExtractors);
                    if (extractedOpt && !extractedOpt->empty()) {
                        metaFacade.updateExtractionStatus(d.id, false,
                                                          metadata::ExtractionStatus::Pending,
                                                          "repair fts5 processing");

                        metadata::DocumentContent content;
                        content.documentId = d.id;
                        if (extractedOpt->size() > kMaxTextToPersistInMetadataBytes) {
                            content.contentText =
                                extractedOpt->substr(0, kMaxTextToPersistInMetadataBytes);
                        } else {
                            content.contentText = *extractedOpt;
                        }
                        content.extractionMethod = "repair";
                        auto contentResult = meta->insertContent(content);

                        // Cap text for FTS5 indexing too — SQLite cannot bind strings > ~2 GB
                        // and very large documents cause "string or blob too big" errors.
                        const auto& textForIndex =
                            (extractedOpt->size() > kMaxTextToPersistInMetadataBytes)
                                ? content.contentText
                                : *extractedOpt;
                        auto ir = meta->indexDocumentContent(d.id, d.fileName, textForIndex,
                                                             effectiveMime);

                        if (ir && contentResult) {
                            metaFacade.updateExtractionStatus(
                                d.id, true, metadata::ExtractionStatus::Success, "");
                            result.succeeded++;
                        } else {
                            static const std::string kUnknownFailure = "unknown";
                            const std::string& failMsg =
                                !contentResult ? contentResult.error().message
                                               : (!ir ? ir.error().message : kUnknownFailure);
                            metaFacade.updateExtractionStatus(
                                d.id, false, metadata::ExtractionStatus::Failed, failMsg);
                            result.failed++;
                        }
                    } else {
                        metaFacade.updateExtractionStatus(d.id, false,
                                                          metadata::ExtractionStatus::Skipped,
                                                          "No extractable text");
                        result.skipped++;
                    }
                } catch (const std::exception& e) {
                    metaFacade.updateExtractionStatus(d.id, false,
                                                      metadata::ExtractionStatus::Failed, e.what());
                    result.failed++;
                }

                if (slice.exhausted(budget)) {
                    brokeEarly = true;
                    break;
                }
            }

            if (!brokeEarly && docs.value().size() < static_cast<std::size_t>(opts.limit)) {
                finished = true;
                break;
            }
        }

        if (progress && slice.processed > 0) {
            RepairEvent ev;
            ev.phase = "repairing";
            ev.operation = "fts5";
            ev.processed = docsSeen;
            ev.total = 0;
            ev.succeeded = result.succeeded;
            ev.failed = result.failed;
            ev.skipped = result.skipped;
            ev.message = "Completed FTS5 repair slice through document id " +
                         std::to_string(slice.cursorDocumentId);
            progress(ev);
        }
        std::this_thread::yield();
    }

    result.message = "FTS5 rebuild: " + std::to_string(result.succeeded) + " ok, " +
                     std::to_string(result.failed) + " failed, " + std::to_string(result.skipped) +
                     " skipped";
    if (!dryRun) {
        metaFacade.flush();
    }
    return result;
}

namespace {
// Without an adopted provider every queued job is marked failed by the embedding service and no
// vector is written. Returns the message to report instead of queueing; a host that supplies no
// provider getter has no provider either.
std::optional<std::string> embeddingProviderUnavailable(const RepairServiceContext& ctx,
                                                        std::size_t documents) {
    std::shared_ptr<IModelProvider> provider;
    if (ctx.getModelProvider) {
        try {
            provider = ctx.getModelProvider();
        } catch (const std::exception& e) {
            spdlog::debug("RepairService: getModelProvider failed: {}", e.what());
        } catch (...) {
            spdlog::debug("RepairService: getModelProvider failed");
        }
    }
    if (provider && provider->isAvailable()) {
        return std::nullopt;
    }
    std::string message = "No embedding provider is available; " + std::to_string(documents) +
                          " documents were not embedded. Check [embeddings] backend/enable and "
                          "[daemon] enable/auto_load_plugins, then `yams daemon status -d`.";
    spdlog::warn("RepairService: {}", message);
    return message;
}

struct PreparedEmbeddingRepair {
    RepairOperationResult result;
    std::shared_ptr<metadata::IMetadataRepository> meta;
    std::vector<std::string> hashes;
    std::string modelName;
    bool ready{false};
};

std::string resolveEmbeddingRepairModelName(const RepairServiceContext& ctx,
                                            const std::string& requestedModel) {
    std::string modelName = requestedModel;
    auto tryResolve = [&](const char* label, const std::function<std::string()>& fn) {
        if (!modelName.empty() || !fn) {
            return;
        }
        try {
            modelName = fn();
        } catch (const std::exception& e) {
            spdlog::debug("RepairService: {} failed: {}", label, e.what());
        } catch (...) {
            spdlog::debug("RepairService: {} failed", label);
        }
    };
    tryResolve("resolvePreferredModel", ctx.resolvePreferredModel);
    tryResolve("getEmbeddingModelName", ctx.getEmbeddingModelName);
    return modelName;
}

PreparedEmbeddingRepair prepareEmbeddingRepairCandidates(const RepairServiceContext& ctx,
                                                         const RepairRequest& req,
                                                         const RepairService::ProgressFn& progress,
                                                         const std::function<bool()>& isCanceled,
                                                         const char* logTag) {
    PreparedEmbeddingRepair prepared;
    prepared.result.operation = "embeddings";

    prepared.meta = ctx.getMetadataRepo ? ctx.getMetadataRepo() : nullptr;
    if (!prepared.meta) {
        prepared.result.message = "Metadata not available";
        return prepared;
    }

    emitRepairProgress(progress, "embeddings", "repairing", 0, 0, 0, 0, 0,
                       "Scanning metadata candidates for missing embeddings");

    auto candidateScanResult =
        yams::repair::selectEmbeddingRepairCandidates(*prepared.meta, req.includeMime, req.force);
    if (!candidateScanResult) {
        prepared.result.message = "Failed to query";
        return prepared;
    }
    auto candidateScan = std::move(candidateScanResult.value());
    prepared.hashes = std::move(candidateScan.documentHashes);

    spdlog::info("RepairService::{} candidates: scanned={} eligible={} "
                 "eligible_by_mime={} eligible_by_extracted_text={} excluded_samples=[{}] "
                 "force={} missing_only_query={}",
                 logTag, candidateScan.documentsScanned, prepared.hashes.size(),
                 candidateScan.eligibleByMime, candidateScan.eligibleByExtractedText,
                 candidateScan.excludedSamples.size(), req.force ? 1 : 0, req.force ? 0 : 1);

    emitRepairProgress(progress, "embeddings", "repairing", 0, prepared.hashes.size(), 0, 0, 0,
                       "Found " + std::to_string(prepared.hashes.size()) +
                           " eligible documents missing embeddings");

    prepared.result.processed = prepared.hashes.size();
    prepared.result.skipped = 0;

    if (prepared.hashes.empty()) {
        prepared.result.message = "No eligible documents";
        return prepared;
    }

    if (req.dryRun) {
        prepared.result.skipped += prepared.hashes.size();
        prepared.result.message =
            "Would generate embeddings for " + std::to_string(prepared.hashes.size()) + " docs";
        return prepared;
    }

    prepared.modelName = resolveEmbeddingRepairModelName(ctx, req.embeddingModel);
    if (req.foreground && prepared.modelName.empty()) {
        prepared.result.failed = prepared.hashes.size();
        prepared.result.message = "No embedding model configured";
        return prepared;
    }
    if (auto unavailable = embeddingProviderUnavailable(ctx, prepared.hashes.size())) {
        prepared.result.failed = prepared.hashes.size();
        prepared.result.message = std::move(*unavailable);
        return prepared;
    }
    if (isCanceled()) {
        prepared.result.failed = prepared.hashes.size();
        prepared.result.message = "Repair canceled";
        return prepared;
    }

    prepared.ready = true;
    return prepared;
}
} // namespace

boost::asio::awaitable<RepairOperationResult>
RepairService::generateMissingEmbeddingsAsync(const RepairRequest& req, const ProgressFn& progress,
                                              std::atomic<bool>* cancelRequested,
                                              RepairScanGovernance governance) {
    governance.foreground = governance.foreground || req.foreground;
    if (!governance.cancelRequested) {
        governance.cancelRequested = cancelRequested;
    }
    {
        RepairOperationResult entryResult;
        entryResult.operation = "embeddings";
        GovernedCorpusScan scan(
            "embeddings", [this] { return isShuttingDown(); }, governance, progress);
        if (!scan.admit(entryResult)) {
            co_return entryResult;
        }
    }
    auto isCanceled = [&]() {
        return cancelRequested && cancelRequested->load(std::memory_order_relaxed);
    };

    auto prepared = prepareEmbeddingRepairCandidates(ctx_, req, progress, isCanceled,
                                                     "generateMissingEmbeddingsAsync");
    if (!prepared.ready) {
        co_return prepared.result;
    }
    auto& result = prepared.result;
    auto& meta = prepared.meta;
    const auto& hashes = prepared.hashes;
    const auto& modelName = prepared.modelName;

    const uint32_t embedCap = TuneAdvisor::embedJobChannelCapacity();
    auto embedQ = InternalEventBus::instance().get_or_create_channel<InternalEventBus::EmbedJob>(
        "embed_jobs", embedCap);
    const std::size_t batchSize = std::max<std::size_t>(1u, maxBatch_.load());
    boost::asio::steady_timer timer(co_await boost::asio::this_coro::executor);

    for (std::size_t i = 0; i < hashes.size(); i += batchSize) {
        if (isCanceled()) {
            result.failed += (hashes.size() - i);
            result.message = "Repair canceled";
            co_return result;
        }

        const std::size_t end = std::min(i + batchSize, hashes.size());
        std::vector<std::string> batch(hashes.begin() + static_cast<std::ptrdiff_t>(i),
                                       hashes.begin() + static_cast<std::ptrdiff_t>(end));
        const std::size_t batchIndex = (i / batchSize) + 1;
        const std::size_t totalBatches = (hashes.size() + batchSize - 1) / batchSize;

        submitRepairStatusUpdate(ctx_, meta, batch, metadata::RepairStatus::Processing,
                                 "RepairService::executeBatch/processing");

        InternalEventBus::EmbedJob job{batch,
                                       static_cast<uint32_t>(batch.size()),
                                       !req.force,
                                       modelName,
                                       std::vector<InternalEventBus::EmbedPreparedDoc>{},
                                       nullptr};
        // Batch semantic graph maintenance outside the per-job embedding hot path.
        // Per-job corpus scans cause large transient heap spikes during repair.
        job.updateSemanticGraph = false;
        // Nobody waits for these jobs here, so the embedding service counts what they commit.
        // The foreground path below adds its own results and must not set this.
        job.fromRepair = true;

        const std::string jobLabel =
            "embed batch " + std::to_string(batchIndex) + "/" + std::to_string(totalBatches);
        const bool queued = co_await queueWithBackoff(
            embedQ, std::move(job), timer, shutdownState_ ? shutdownState_->running : running_,
            jobLabel, batch.size(), 50, 1000, isCanceled);
        if (!queued) {
            submitRepairStatusUpdate(ctx_, meta, batch, metadata::RepairStatus::Pending,
                                     "RepairService::executeBatch/rollback");
            InternalEventBus::instance().incEmbedDropped(batch.size());
            if (isCanceled()) {
                result.failed += (hashes.size() - i);
                result.message = "Repair canceled";
                co_return result;
            }
            result.failed += batch.size();
            continue;
        }

        InternalEventBus::instance().incEmbedQueued(batch.size());
        TuningManager::notifyWakeup();
        result.succeeded += batch.size();
        result.processed = result.succeeded + result.failed + result.skipped;

        emitRepairProgress(progress, "embeddings", "repairing", std::min(end, hashes.size()),
                           hashes.size(), result.succeeded, result.failed, result.skipped,
                           "queued daemon embed batch " + std::to_string(batchIndex) + "/" +
                               std::to_string(totalBatches));
    }

    result.message = "Queued " + std::to_string(result.succeeded) + " docs for embedding";
    co_return result;
}

RepairOperationResult RepairService::generateMissingEmbeddings(const RepairRequest& req,
                                                               const ProgressFn& progress,
                                                               std::atomic<bool>* cancelRequested,
                                                               RepairScanGovernance governance) {
    governance.foreground = governance.foreground || req.foreground;
    if (!governance.cancelRequested) {
        governance.cancelRequested = cancelRequested;
    }
    if (!req.foreground) {
        boost::asio::io_context io;
        auto fut = boost::asio::co_spawn(
            io, generateMissingEmbeddingsAsync(req, progress, cancelRequested, governance),
            boost::asio::use_future);
        io.run();
        return fut.get();
    }
    {
        RepairOperationResult entryResult;
        entryResult.operation = "embeddings";
        GovernedCorpusScan scan(
            "embeddings", [this] { return isShuttingDown(); }, governance, progress);
        if (!scan.admit(entryResult)) {
            return entryResult;
        }
    }

    auto isCanceled = [&]() {
        return cancelRequested && cancelRequested->load(std::memory_order_relaxed);
    };

    auto prepared = prepareEmbeddingRepairCandidates(ctx_, req, progress, isCanceled,
                                                     "generateMissingEmbeddings");
    if (!prepared.ready) {
        return prepared.result;
    }
    auto& result = prepared.result;
    auto& meta = prepared.meta;
    const auto& hashes = prepared.hashes;
    const auto& modelName = prepared.modelName;

    const uint32_t embedCap = TuneAdvisor::embedJobChannelCapacity();
    auto embedQ = InternalEventBus::instance().get_or_create_channel<InternalEventBus::EmbedJob>(
        "embed_jobs", embedCap);

    const std::size_t batchSize = std::max<std::size_t>(1u, maxBatch_.load());
    const std::size_t totalDocs = hashes.size();
    const std::size_t totalBatches = (hashes.size() + batchSize - 1) / batchSize;
    std::size_t completedDocs = 0;
    std::size_t failedDocs = 0;
    std::size_t skippedDocs = 0;

    for (std::size_t i = 0; i < hashes.size(); i += batchSize) {
        if (isCanceled()) {
            result.failed += (hashes.size() - i);
            result.message = "Repair canceled";
            return result;
        }

        const std::size_t end = std::min(i + batchSize, hashes.size());
        std::vector<std::string> batch(hashes.begin() + static_cast<std::ptrdiff_t>(i),
                                       hashes.begin() + static_cast<std::ptrdiff_t>(end));
        const std::size_t batchIndex = i / batchSize;

        submitRepairStatusUpdate(ctx_, meta, batch, metadata::RepairStatus::Processing,
                                 "RepairService::executeBatchMonitored/processing");

        auto monitor = std::make_shared<InternalEventBus::EmbedJobMonitor>();
        monitor->totalDocs = batch.size();
        monitor->phase = "queued";
        monitor->detail = "queued daemon embed batch";

        InternalEventBus::EmbedJob job{batch,
                                       static_cast<uint32_t>(batch.size()),
                                       !req.force,
                                       modelName,
                                       std::vector<InternalEventBus::EmbedPreparedDoc>{},
                                       monitor};
        // Batch semantic graph maintenance outside the per-job embedding hot path.
        // Per-job corpus scans cause large transient heap spikes during repair.
        job.updateSemanticGraph = false;

        auto isStopping = [&]() {
            return isCanceled() ||
                   (shutdownState_ && !shutdownState_->running.load(std::memory_order_acquire));
        };

        int retries = 0;
        bool pushed = false;
        while (!pushed && retries < 20 && !isStopping()) {
            pushed = embedQ->try_push(job);
            if (!pushed) {
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(50 * (1 << std::min(retries, 5))));
                retries++;
            }
        }

        if (!pushed) {
            failedDocs += batch.size();
            result.failed += batch.size();
            submitRepairStatusUpdate(ctx_, meta, batch, metadata::RepairStatus::Pending,
                                     "RepairService::executeBatchMonitored/rollback");
            InternalEventBus::instance().incEmbedDropped();
            if (isStopping()) {
                result.message = "Repair canceled";
                return result;
            }
            continue;
        }

        InternalEventBus::instance().incEmbedQueued();
        TuningManager::notifyWakeup();

        std::size_t lastReportedProcessed = static_cast<std::size_t>(-1);
        auto lastReport = std::chrono::steady_clock::time_point{};
        while (true) {
            if (isStopping()) {
                monitor->cancelRequested.store(true, std::memory_order_relaxed);
                monitor->cv.notify_all();
                result.message = "Repair canceled";
                return result;
            }

            std::size_t batchCompleted = 0;
            std::size_t batchFailed = 0;
            std::size_t batchSkipped = 0;
            std::size_t batchProcessed = 0;
            std::string batchPhase = "queued";
            std::string batchDetail;
            bool batchDone = false;
            {
                std::unique_lock<std::mutex> lk(monitor->mutex);
                monitor->cv.wait_for(lk, std::chrono::milliseconds(250));
                batchCompleted = static_cast<std::size_t>(monitor->succeededDocs);
                batchFailed = static_cast<std::size_t>(monitor->failedDocs);
                batchSkipped = static_cast<std::size_t>(monitor->skippedDocs);
                batchProcessed = static_cast<std::size_t>(monitor->processedDocs);
                batchPhase = monitor->phase;
                batchDetail = monitor->detail;
                batchDone = monitor->done;
            }

            const auto now = std::chrono::steady_clock::now();
            if (progress && (batchProcessed != lastReportedProcessed ||
                             lastReport.time_since_epoch().count() == 0 ||
                             (now - lastReport) >= std::chrono::seconds(1))) {
                RepairEvent ev;
                ev.phase = "repairing";
                ev.operation = "embeddings";
                ev.processed = completedDocs + failedDocs + skippedDocs + batchProcessed;
                ev.total = totalDocs;
                ev.succeeded = completedDocs + batchCompleted;
                ev.failed = failedDocs + batchFailed;
                ev.skipped = skippedDocs + batchSkipped;
                if (batchDone) {
                    ev.message = "completed daemon embed batch " + std::to_string(batchIndex + 1) +
                                 "/" + std::to_string(totalBatches);
                } else {
                    ev.message = "daemon embed batch " + std::to_string(batchIndex + 1) + "/" +
                                 std::to_string(totalBatches) + " phase=" + batchPhase;
                    if (!batchDetail.empty()) {
                        ev.message += " " + batchDetail;
                    }
                }
                progress(ev);
                lastReportedProcessed = batchProcessed;
                lastReport = now;
            }

            if (batchDone) {
                completedDocs += batchCompleted;
                failedDocs += batchFailed;
                skippedDocs += batchSkipped;
                result.processed = completedDocs + failedDocs + skippedDocs;
                result.succeeded = completedDocs;
                result.failed = failedDocs;
                result.skipped = skippedDocs;
                break;
            }

            std::this_thread::sleep_for(std::chrono::milliseconds(250));
        }
    }

    // No explicit finalize needed — the coordinator manages the bulk window.
    if (req.repairTopology && result.succeeded > 0 && ctx_.rebuildSemanticNeighborGraph) {
        auto semanticResult =
            ctx_.rebuildSemanticNeighborGraph("repair_service.embedding_batch", modelName);
        if (!semanticResult) {
            spdlog::warn("RepairService: deferred semantic neighbor rebuild failed: {}",
                         semanticResult.error().message);
        } else if (progress) {
            RepairEvent ev;
            ev.phase = "repairing";
            ev.operation = "embeddings";
            ev.processed = result.processed;
            ev.total = totalDocs;
            ev.succeeded = result.succeeded;
            ev.failed = result.failed;
            ev.skipped = result.skipped;
            ev.message =
                "rebuilt semantic neighbor graph edges=" + std::to_string(semanticResult.value());
            progress(ev);
        }
    }
    result.message = "Generated " + std::to_string(result.succeeded) + " embeddings";
    if (result.skipped > 0 || result.failed > 0) {
        result.message += ", skipped=" + std::to_string(result.skipped) +
                          ", failed=" + std::to_string(result.failed);
    }
    if (state_) {
        // Add, not overwrite: background repair counts into the same field.
        state_->stats.repairEmbeddingsGenerated.fetch_add(result.succeeded,
                                                          std::memory_order_relaxed);
        state_->stats.repairEmbeddingsSkipped.store(result.skipped, std::memory_order_relaxed);
        state_->stats.repairFailedOperations.store(result.failed, std::memory_order_relaxed);
    }
    return result;
}

RepairOperationResult RepairService::repairP2pWatermark(const RepairRequest& req,
                                                        const ProgressFn& progress) {
    YAMS_ZONE_SCOPED_N("RepairSvc::repairP2pWatermark");
    RepairOperationResult result;
    result.operation = "p2p";
    if (!ctx_.repairP2pWatermark) {
        result.message = "Direct P2P watermark repair is unavailable in this runtime";
        result.skipped = 1;
        return result;
    }

    auto repair = ctx_.repairP2pWatermark(req.dryRun, req.force);
    if (!repair) {
        result.processed = 1;
        result.failed = 1;
        result.message = repair.error().message;
        return result;
    }

    const auto& outcome = repair.value();
    result.processed = 1;
    if (outcome.repaired) {
        result.succeeded = 1;
    } else {
        result.skipped = 1;
    }
    result.message = outcome.message;
    if (progress) {
        RepairEvent ev;
        ev.phase = outcome.repaired ? "completed" : "checked";
        ev.operation = "p2p";
        ev.processed = result.processed;
        ev.total = 1;
        ev.succeeded = result.succeeded;
        ev.failed = result.failed;
        ev.skipped = result.skipped;
        ev.message = outcome.message;
        progress(ev);
    }
    return result;
}

RepairOperationResult RepairService::optimizeDatabase(bool dryRun, bool verbose,
                                                      ProgressFn progress,
                                                      std::atomic<bool>* cancelRequested) {
    (void)verbose;
    RepairOperationResult result;
    result.operation = "optimize";

    namespace fs = std::filesystem;
    fs::path dbPath = cfg_.dataDir / "yams.db";
    fs::path vecDbPath = cfg_.dataDir / "vectors.db";
    fs::path refsDbPath = cfg_.dataDir / "storage" / "refs.db";

    int dbCount = 0;
    if (fs::exists(dbPath))
        dbCount++;
    if (fs::exists(vecDbPath))
        dbCount++;
    if (fs::exists(refsDbPath))
        dbCount++;

    if (dbCount == 0) {
        result.message = "No databases found";
        return result;
    }

    result.processed = dbCount;

    if (dryRun) {
        result.skipped = dbCount;
        result.message = "Would optimize " + std::to_string(dbCount) + " database(s)";
        return result;
    }

    int succeeded = 0;
    std::string failMsg;

    // Helper: run live-safe SQLite maintenance for a single database.
    //
    // Avoid VACUUM here. `repair` runs inside the daemon while the same process owns long-lived
    // metadata/vector connections. Keep daemon repair maintenance bounded: checkpoint
    // opportunistically and let SQLite's PRAGMA optimize choose cheap work.
    auto emitOpt = [&](const char* label, std::string message) {
        emitRepairProgress(progress, "optimize", "repairing", result.processed, 0, succeeded,
                           result.failed, 0, std::string(label) + ": " + std::move(message));
    };

    auto optimizeOne = [&](const fs::path& path, const char* label) {
        SqliteMaintenanceHandle conn;
        if (!conn.open(path, label, failMsg)) {
            return false;
        }
        emitOpt(label, "checkpointing WAL");
        conn.checkpointWalPassive(label);
        emitOpt(label, "running PRAGMA optimize");
        const bool ok = conn.runPragmaOptimize(label, failMsg);
        if (ok) {
            emitOpt(label, "optimized");
        }
        return ok;
    };

    auto optimizeRefsDb = [&](const fs::path& path) {
        constexpr const char* label = "storage/refs.db";
        SqliteMaintenanceHandle conn;
        if (!conn.open(path, label, failMsg)) {
            return false;
        }
        auto execSql = [&](const char* sql, bool recordFailure = true,
                           const char* errLabel = nullptr) {
            return conn.exec(sql, label, failMsg, recordFailure, errLabel);
        };

        // 1. Prune bloated ref_audit_log and committed ref_transaction_ops/ref_transactions
        //    via DROP+CREATE inside a transaction (never DELETE over millions of rows).
        const bool hasAuditLog = conn.tableExists("ref_audit_log");
        const bool hasTxns = conn.tableExists("ref_transactions");
        const bool hasTxnOps = conn.tableExists("ref_transaction_ops");

        const bool preHasAudit =
            hasAuditLog && conn.hasAnyRow("SELECT 1 FROM ref_audit_log LIMIT 1");
        const bool preHasTxns = hasTxns && conn.hasAnyRow("SELECT 1 FROM ref_transactions LIMIT 1");
        const bool preHasOps =
            hasTxnOps && conn.hasAnyRow("SELECT 1 FROM ref_transaction_ops LIMIT 1");
        const bool preHasPending =
            preHasTxns &&
            conn.hasAnyRow("SELECT 1 FROM ref_transactions WHERE state = 'PENDING' LIMIT 1");

        bool pruneOk = true;
        if (preHasAudit || (!preHasPending && (preHasTxns || preHasOps))) {
            emitOpt(label, "pruning audit and transaction logs");
            const bool fkWasOn = conn.queryInt64("PRAGMA foreign_keys").value_or(1) != 0;
            struct ForeignKeysRestore {
                sqlite3* handle;
                bool restore;
                ~ForeignKeysRestore() {
                    if (restore && handle) {
                        sqlite3_exec(handle, "PRAGMA foreign_keys = ON", nullptr, nullptr, nullptr);
                    }
                }
            } fkRestore{conn.get(), fkWasOn};

            if (fkWasOn) {
                execSql("PRAGMA foreign_keys = OFF", false);
            }

            if (execSql("BEGIN IMMEDIATE", true, "begin prune transaction")) {
                bool prunedAudit = false;
                bool prunedTxns = false;

                if (hasAuditLog && conn.hasAnyRow("SELECT 1 FROM ref_audit_log LIMIT 1")) {
                    pruneOk = execSql(
                        R"(
                            DROP TABLE IF EXISTS ref_audit_log;
                            CREATE TABLE ref_audit_log (
                                log_id INTEGER PRIMARY KEY AUTOINCREMENT,
                                timestamp INTEGER NOT NULL,
                                operation TEXT NOT NULL,
                                block_hash TEXT,
                                old_value INTEGER,
                                new_value INTEGER,
                                transaction_id INTEGER,
                                details TEXT
                            );
                            CREATE INDEX IF NOT EXISTS idx_audit_timestamp
                                ON ref_audit_log(timestamp);
                            CREATE INDEX IF NOT EXISTS idx_audit_block
                                ON ref_audit_log(block_hash);
                        )",
                        true, "prune ref_audit_log");
                    prunedAudit = pruneOk;
                }

                if (pruneOk && (hasTxns || hasTxnOps)) {
                    const bool txnNonEmpty =
                        hasTxns && conn.hasAnyRow("SELECT 1 FROM ref_transactions LIMIT 1");
                    const bool opsNonEmpty =
                        hasTxnOps && conn.hasAnyRow("SELECT 1 FROM ref_transaction_ops LIMIT 1");
                    const bool hasPending =
                        txnNonEmpty &&
                        conn.hasAnyRow(
                            "SELECT 1 FROM ref_transactions WHERE state = 'PENDING' LIMIT 1");
                    if (!hasPending && (txnNonEmpty || opsNonEmpty)) {
                        pruneOk = execSql(
                            R"(
                                DROP TABLE IF EXISTS ref_transaction_ops;
                                DROP TABLE IF EXISTS ref_transactions;
                                CREATE TABLE ref_transactions (
                                    transaction_id INTEGER PRIMARY KEY AUTOINCREMENT,
                                    start_timestamp INTEGER NOT NULL,
                                    commit_timestamp INTEGER,
                                    state TEXT NOT NULL DEFAULT 'PENDING',
                                    description TEXT,
                                    CHECK (state IN ('PENDING', 'COMMITTED', 'ROLLED_BACK'))
                                );
                                CREATE TABLE ref_transaction_ops (
                                    op_id INTEGER PRIMARY KEY AUTOINCREMENT,
                                    transaction_id INTEGER NOT NULL,
                                    block_hash TEXT NOT NULL,
                                    operation TEXT NOT NULL,
                                    delta INTEGER NOT NULL DEFAULT 1,
                                    block_size INTEGER,
                                    timestamp INTEGER NOT NULL,
                                    FOREIGN KEY (transaction_id)
                                        REFERENCES ref_transactions(transaction_id),
                                    CHECK (operation IN ('INCREMENT', 'DECREMENT')),
                                    CHECK (delta > 0)
                                );
                                CREATE INDEX IF NOT EXISTS idx_transaction_ops
                                    ON ref_transaction_ops(transaction_id);
                            )",
                            true, "prune ref_transactions/ref_transaction_ops");
                        prunedTxns = pruneOk;
                    }
                }

                if (pruneOk && execSql("COMMIT", true, "commit prune transaction")) {
                    spdlog::info("[Optimize] {} pruned audit_log={} transaction_logs={}", label,
                                 prunedAudit, prunedTxns);
                } else {
                    if (sqlite3_get_autocommit(conn.get()) == 0) {
                        sqlite3_exec(conn.get(), "ROLLBACK", nullptr, nullptr, nullptr);
                    }
                    pruneOk = false;
                }
            } else {
                pruneOk = false;
            }
        }

        // 2. Reclaim freed space: incremental_vacuum when auto_vacuum == INCREMENTAL (2);
        //    otherwise upgrade to INCREMENTAL + VACUUM when shouldVacuumSqlite & space checks pass.
        const auto autoVacuum = conn.queryInt64("PRAGMA auto_vacuum").value_or(0);
        if (autoVacuum == 2) {
            emitOpt(label, "reclaiming free pages (incremental_vacuum)");
            execSql("PRAGMA incremental_vacuum(4096)", false);
            execSql("PRAGMA wal_checkpoint(TRUNCATE)", false);
            spdlog::info("[Optimize] {} incremental_vacuum + WAL truncate completed", label);
        } else {
            std::error_code sizeEc;
            const auto fileBytes = static_cast<std::uint64_t>(fs::file_size(path, sizeEc));
            const auto pageCount = conn.queryInt64("PRAGMA page_count");
            const auto freePageCount = conn.queryInt64("PRAGMA freelist_count");
            const auto pageSize = conn.queryInt64("PRAGMA page_size");
            const bool canCheckVacuum = !sizeEc && pageCount && freePageCount && pageSize &&
                                        *pageCount > 0 && *freePageCount >= 0 && *pageSize > 0;
            bool vacuumed = false;
            if (canCheckVacuum &&
                shouldVacuumSqlite(fileBytes, static_cast<std::uint64_t>(*pageCount),
                                   static_cast<std::uint64_t>(*freePageCount),
                                   static_cast<std::uint64_t>(*pageSize))) {
                std::error_code spaceEc;
                const auto dirSpace = fs::space(path.parent_path(), spaceEc);
                const std::uint64_t availableBytes =
                    spaceEc ? 0 : static_cast<std::uint64_t>(dirSpace.available);
                const std::uint64_t liveBytes =
                    static_cast<std::uint64_t>(*pageCount - *freePageCount) *
                    static_cast<std::uint64_t>(*pageSize);
                std::error_code tempEc;
                const auto tempDir = fs::temp_directory_path(tempEc);
                const auto tempSpace = tempEc ? dirSpace : fs::space(tempDir, tempEc);
                const std::uint64_t tempAvailable =
                    tempEc ? availableBytes : static_cast<std::uint64_t>(tempSpace.available);

                if (hasSpaceForSqliteVacuum(fileBytes, availableBytes) &&
                    tempAvailable > liveBytes) {
                    emitOpt(label, "enabling incremental auto_vacuum and compacting");
                    execSql("PRAGMA temp_store = FILE", false);
                    execSql("PRAGMA auto_vacuum = INCREMENTAL", false);

                    bool aborted = false;
                    const auto shouldAbort = [this, cancelRequested]() {
                        return (cancelRequested &&
                                cancelRequested->load(std::memory_order_relaxed)) ||
                               (shutdownState_ &&
                                !shutdownState_->running.load(std::memory_order_acquire));
                    };
                    struct AbortContext {
                        const decltype(shouldAbort)* shouldAbortFn;
                        bool* abortedFlag;
                    } abortCtx{&shouldAbort, &aborted};

                    sqlite3_progress_handler(
                        conn.get(), 1000,
                        [](void* raw) -> int {
                            auto* ctx = static_cast<AbortContext*>(raw);
                            if ((*ctx->shouldAbortFn)()) {
                                *ctx->abortedFlag = true;
                                return 1;
                            }
                            return 0;
                        },
                        &abortCtx);

                    char* errMsg = nullptr;
                    const int rc = sqlite3_exec(conn.get(), "VACUUM", nullptr, nullptr, &errMsg);
                    sqlite3_progress_handler(conn.get(), 0, nullptr, nullptr);
                    if (rc == SQLITE_OK) {
                        vacuumed = true;
                        execSql("PRAGMA wal_checkpoint(TRUNCATE)", false);
                        spdlog::info("[Optimize] {} upgraded to auto_vacuum=INCREMENTAL and "
                                     "compacted",
                                     label);
                    } else {
                        std::string error = errMsg ? errMsg : sqlite3_errmsg(conn.get());
                        sqlite3_free(errMsg);
                        if (aborted || rc == SQLITE_INTERRUPT) {
                            spdlog::info("[Optimize] {} VACUUM interrupted by cancellation", label);
                        } else {
                            spdlog::warn("[Optimize] {} VACUUM skipped/failed: {}", label, error);
                        }
                    }
                } else {
                    spdlog::info("[Optimize] {} skipping VACUUM: insufficient free disk space",
                                 label);
                }
            }
            if (!vacuumed) {
                emitOpt(label, "checkpointing WAL");
                conn.checkpointWalPassive(label);
            }
        }

        emitOpt(label, "running PRAGMA optimize");
        const bool ok = pruneOk && conn.runPragmaOptimize(label, failMsg);
        if (ok) {
            emitOpt(label, "optimized");
        }
        return ok;
    };

    if (fs::exists(dbPath)) {
        if (auto metaRepo = ctx_.getMetadataRepo ? ctx_.getMetadataRepo() : nullptr) {
            emitOpt("yams.db", "compressing legacy document_content rows");
            const auto shouldCancel = [this, cancelRequested]() {
                return (cancelRequested && cancelRequested->load(std::memory_order_relaxed)) ||
                       (shutdownState_ && !shutdownState_->running.load(std::memory_order_acquire));
            };
            auto compressRes = metaRepo->compressUncompressedContent(500, shouldCancel);
            if (!compressRes) {
                spdlog::warn("[Optimize] yams.db content compression backfill failed: {}",
                             compressRes.error().message);
            } else if (compressRes.value().rowsCompressed > 0) {
                const auto& st = compressRes.value();
                spdlog::info("[Optimize] yams.db compressed {}/{} legacy document_content rows "
                             "({} -> {} bytes, cancelled={})",
                             st.rowsCompressed, st.rowsScanned, st.bytesBefore, st.bytesAfter,
                             st.cancelled);
            }
        }
        if (optimizeOne(dbPath, "yams.db")) {
            succeeded++;
        }
    }
    if (fs::exists(vecDbPath) && optimizeOne(vecDbPath, "vectors.db")) {
        succeeded++;
    }
    if (fs::exists(refsDbPath) && optimizeRefsDb(refsDbPath)) {
        succeeded++;
    }

    result.succeeded = succeeded;
    result.failed = dbCount - succeeded;

    if (result.failed == 0) {
        result.message = "All databases optimized";
    } else {
        result.message = "Optimize partially failed: " + failMsg;
    }

    return result;
}

} // namespace yams::daemon
