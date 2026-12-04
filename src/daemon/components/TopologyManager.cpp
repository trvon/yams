#include <yams/daemon/components/TopologyManager.h>

#include <spdlog/spdlog.h>
#include <algorithm>
#include <chrono>
#include <limits>
#include <string>
#include <string_view>
#include <yams/config/config_helpers.h>
#include <yams/core/assert.hpp>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/profiling.h>

#include <yams/daemon/components/TopologyTuner.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/search/topological_quality.h>
#include <yams/vector/vector_database.h>

#include <yams/topology/topology_baseline.h>
#include <yams/topology/topology_factory.h>
#include <yams/topology/topology_input_extractor.h>
#include <yams/topology/topology_metadata_store.h>
#include <yams/topology/topology_route_fit_stage.h>

namespace yams::daemon {

using yams::Error;
using yams::ErrorCode;
using yams::Result;

namespace {

std::string envOr(const char* name, std::string_view fallback) {
    const auto raw = yams::config::getenv_optional(name);
    if (raw && !raw->empty()) {
        return *raw;
    }
    return std::string{fallback};
}

double envDoubleOr(const char* name, double fallback) {
    const auto raw = yams::config::getenv_optional(name);
    if (!raw || raw->empty()) {
        return fallback;
    }
    try {
        return std::stod(*raw);
    } catch (...) {
        return fallback;
    }
}

std::size_t envSizeOr(const char* name, std::size_t fallback) {
    const auto raw = yams::config::getenv_optional(name);
    if (!raw || raw->empty()) {
        return fallback;
    }
    try {
        return static_cast<std::size_t>(std::stoull(*raw));
    } catch (...) {
        return fallback;
    }
}

bool envBoolOr(const char* name, bool fallback) {
    const auto raw = yams::config::getenv_optional(name);
    if (!raw || raw->empty()) {
        return fallback;
    }
    const std::string_view v{*raw};
    if (v == "0" || v == "false" || v == "False" || v == "no" || v == "off") {
        return false;
    }
    if (v == "1" || v == "true" || v == "True" || v == "yes" || v == "on") {
        return true;
    }
    return fallback;
}

void applyConstructionPurityDefaults(topology::TopologyBuildConfig& buildConfig) {
    // Default above 0 — zero admits every reciprocal edge and collapses CC.
    buildConfig.minEdgeScore = envDoubleOr("YAMS_TOPOLOGY_MIN_EDGE_SCORE", 0.25);
    // Lean ConstructionGates default.
    buildConfig.maxComponentDocs = envSizeOr("YAMS_TOPOLOGY_MAX_COMPONENT_DOCS", 64);
    buildConfig.reciprocalOnly = envBoolOr("YAMS_TOPOLOGY_RECIPROCAL_ONLY", true);
}

std::string computeCellIdentity() {
    std::string identity;
    identity.reserve(128);
    identity.append("topk=");
    identity.append(envOr("YAMS_GRAPH_SEMANTIC_TOPK", "default"));
    identity.append(";thr=");
    identity.append(envOr("YAMS_GRAPH_SEMANTIC_THRESHOLD", "default"));
    identity.append(";engine=");
    identity.append(envOr("YAMS_TOPOLOGY_ENGINE", "default"));
    identity.append(";reciprocal=");
    identity.append(envOr("YAMS_TOPOLOGY_RECIPROCAL_ONLY", "default"));
    identity.append(";min_edge=");
    identity.append(envOr("YAMS_TOPOLOGY_MIN_EDGE_SCORE", "default"));
    identity.append(";max_neighbors=");
    identity.append(envOr("YAMS_TOPOLOGY_MAX_NEIGHBORS", "default"));
    return identity;
}

bool shouldDeferRebuildForPressure(ResourcePressureLevel& levelOut) noexcept {
    const auto& governor = ResourceGovernor::instance();
    levelOut = governor.getPressureLevel();
    return levelOut >= ResourcePressureLevel::Critical || !governor.canAdmitWork();
}

TopologyManager::RebuildStats makePressureDeferredStats(const std::string& reason, bool dryRun,
                                                        bool fullRebuild, const char* phase,
                                                        ResourcePressureLevel level) {
    TopologyManager::RebuildStats deferred;
    deferred.skipped = true;
    deferred.dryRun = dryRun;
    deferred.fullRebuild = fullRebuild;
    deferred.reason = reason;
    deferred.issues.push_back(std::string("deferred topology rebuild during ") + phase +
                              " under resource pressure (" + std::string(pressureLevelName(level)) +
                              ")");
    return deferred;
}

} // namespace

TopologyManager::TopologyManager(Dependencies deps) : deps_(std::move(deps)) {}

void TopologyManager::markDirty(const std::string& hash) {
    YAMS_ZONE_SCOPED_N("TopologyMgr::markDirty");
    if (hash.empty())
        return;
    std::lock_guard<std::mutex> lock(dirtyMutex_);
    const bool wasEmpty = dirtyHashes_.empty();
    dirtyHashes_.insert(hash);
    if (wasEmpty) {
        std::lock_guard<std::mutex> telemetryLock(telemetryMutex_);
        telemetry_.dirtySinceUnixMillis = nowUnixMillis();
    }
}

void TopologyManager::markDirtyBatch(const std::vector<std::string>& hashes) {
    YAMS_ZONE_SCOPED_N("TopologyMgr::markDirtyBatch");
    if (hashes.empty())
        return;
    std::lock_guard<std::mutex> lock(dirtyMutex_);
    const bool wasEmpty = dirtyHashes_.empty();
    for (const auto& hash : hashes) {
        if (!hash.empty())
            dirtyHashes_.insert(hash);
    }
    if (wasEmpty && !dirtyHashes_.empty()) {
        std::lock_guard<std::mutex> telemetryLock(telemetryMutex_);
        telemetry_.dirtySinceUnixMillis = nowUnixMillis();
    }
}

std::vector<std::string> TopologyManager::getOverlayHashes(std::size_t limit) const {
    YAMS_ZONE_SCOPED_N("TopologyMgr::getOverlayHashes");
    std::vector<std::string> hashes;
    std::lock_guard<std::mutex> lock(dirtyMutex_);
    hashes.reserve(std::min(limit, dirtyHashes_.size()));
    for (const auto& hash : dirtyHashes_) {
        if (hashes.size() >= limit)
            break;
        hashes.push_back(hash);
    }
    return hashes;
}

std::vector<std::string> TopologyManager::drainDirtyHashes() {
    YAMS_ZONE_SCOPED_N("TopologyMgr::drainDirtyHashes");
    std::lock_guard<std::mutex> lock(dirtyMutex_);
    std::vector<std::string> hashes(dirtyHashes_.begin(), dirtyHashes_.end());
    dirtyHashes_.clear();
    return hashes;
}

void TopologyManager::restoreDirtyHashes(const std::vector<std::string>& hashes) {
    YAMS_ZONE_SCOPED_N("TopologyMgr::restoreDirtyHashes");
    if (hashes.empty())
        return;
    std::lock_guard<std::mutex> lock(dirtyMutex_);
    const bool wasEmpty = dirtyHashes_.empty();
    for (const auto& hash : hashes) {
        dirtyHashes_.insert(hash);
    }
    if (wasEmpty && !dirtyHashes_.empty()) {
        std::lock_guard<std::mutex> telemetryLock(telemetryMutex_);
        telemetry_.dirtySinceUnixMillis = nowUnixMillis();
    }
}

bool TopologyManager::hasDirtyHashes() const {
    YAMS_ZONE_SCOPED_N("TopologyMgr::hasDirtyHashes");
    std::lock_guard<std::mutex> lock(dirtyMutex_);
    return !dirtyHashes_.empty();
}

bool TopologyManager::tryScheduleRebuild() {
    YAMS_ZONE_SCOPED_N("TopologyMgr::tryScheduleRebuild");
    if (!autoRebuildEnabled_.load(std::memory_order_acquire)) {
        return false;
    }
    // Audit-fix #1: throttle between rebuild completions. During bulk ingest,
    // every embedding batch fires a tryScheduleRebuild via post_ingest_drain.
    // Without throttling, the daemon spends most of its wall time rebuilding
    // topology on the growing corpus instead of ingesting docs (O(N²) total).
    // The throttle delays scheduling a NEW rebuild until rebuildMinIntervalMs
    // has elapsed since the last rebuild ENDED. Dirty hashes accumulate in
    // dirtyHashes_; the next successful schedule picks them all up at once.
    const auto throttleMs = rebuildMinIntervalMs_.load(std::memory_order_acquire);
    if (throttleMs > 0) {
        const auto nowSteadyMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::steady_clock::now().time_since_epoch())
                                     .count();
        const auto lastEndMs = lastRebuildEndSteadyMillis_.load(std::memory_order_acquire);
        if (lastEndMs > 0 && (nowSteadyMs - lastEndMs) < throttleMs) {
            return false;
        }
    }
    bool expected = false;
    return rebuildScheduled_.compare_exchange_strong(expected, true, std::memory_order_acq_rel);
}

void TopologyManager::clearScheduled() {
    YAMS_ZONE_SCOPED_N("TopologyMgr::clearScheduled");
    // Audit-fix #1: stamp rebuild-end timestamp so the throttle window starts
    // from the moment the prior rebuild finished (not from when it started).
    lastRebuildEndSteadyMillis_.store(std::chrono::duration_cast<std::chrono::milliseconds>(
                                          std::chrono::steady_clock::now().time_since_epoch())
                                          .count(),
                                      std::memory_order_release);
    rebuildScheduled_.store(false, std::memory_order_release);
    YAMS_DCHECK(!rebuildScheduled_.load(std::memory_order_acquire),
                "rebuildScheduled must be false after clearScheduled");
}

TopologyManager::TelemetrySnapshot TopologyManager::getTelemetrySnapshot() const {
    YAMS_ZONE_SCOPED_N("TopologyMgr::getTelemetrySnapshot");
    TelemetrySnapshot snapshot;
    {
        std::lock_guard<std::mutex> lock(telemetryMutex_);
        snapshot = telemetry_;
    }
    {
        std::lock_guard<std::mutex> lock(dirtyMutex_);
        snapshot.dirtyDocumentCount = dirtyHashes_.size();
    }
    snapshot.rebuildRunning = rebuildRunning_.load(std::memory_order_acquire);
    const auto nowMs = nowUnixMillis();
    if (snapshot.lastCompletedUnixSeconds > 0) {
        const auto completedMs = snapshot.lastCompletedUnixSeconds * 1000ULL;
        snapshot.lastSuccessAgeMs = nowMs > completedMs ? nowMs - completedMs : 0;
    }
    if (snapshot.dirtyDocumentCount > 0 && snapshot.dirtySinceUnixMillis > 0) {
        snapshot.rebuildLagMs =
            nowMs > snapshot.dirtySinceUnixMillis ? nowMs - snapshot.dirtySinceUnixMillis : 0;
    } else {
        snapshot.rebuildLagMs = 0;
    }
    if (snapshot.rebuildRunning && snapshot.lastStartedUnixSeconds > 0) {
        const auto startedMs = snapshot.lastStartedUnixSeconds * 1000ULL;
        snapshot.rebuildRunningAgeMs = nowMs > startedMs ? nowMs - startedMs : 0;
    } else {
        snapshot.rebuildRunningAgeMs = 0;
    }
    snapshot.artifactsFresh = !snapshot.rebuildRunning && snapshot.dirtyDocumentCount == 0 &&
                              snapshot.lastRunStored && snapshot.lastCompletedUnixSeconds > 0;
    return snapshot;
}

void TopologyManager::setTopologyTuner(std::shared_ptr<TopologyTuner> tuner) {
    YAMS_ZONE_SCOPED_N("TopologyMgr::setTopologyTuner");
    std::lock_guard<std::mutex> lock(tunerMutex_);
    tuner_ = std::move(tuner);
    tunerCurrentArmId_.clear();
    tunerLastPullTime_ = std::chrono::steady_clock::time_point{};
    tunerLastDuration_ = std::chrono::milliseconds{0};
    tunerLastPullDocCount_ = 0;
}

Result<TopologyManager::RebuildStats>
TopologyManager::rebuildArtifacts(const std::string& reason, bool dryRun,
                                  const std::vector<std::string>& documentHashes,
                                  const std::string& topologyAlgorithm) {
    bool expected = false;
    if (!rebuildRunning_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
        RebuildStats skipped;
        skipped.skipped = true;
        skipped.dryRun = dryRun;
        skipped.fullRebuild = documentHashes.empty();
        skipped.reason = reason;
        skipped.issues.push_back("topology rebuild already in progress");
        return skipped;
    }

    struct Guard {
        std::atomic<bool>& running;
        ~Guard() { running.store(false, std::memory_order_release); }
    } guard{rebuildRunning_};

    const auto startedAt = std::chrono::steady_clock::now();
    const std::string cellIdentity = computeCellIdentity();
    {
        std::lock_guard<std::mutex> lock(telemetryMutex_);
        ++telemetry_.rebuildsTotal;
        telemetry_.lastReason = reason;
        telemetry_.lastRunSucceeded = false;
        telemetry_.lastRunSkipped = false;
        telemetry_.lastRunStored = false;
        telemetry_.lastRunFullRebuild = documentHashes.empty();
        telemetry_.lastStartedUnixSeconds = nowUnixSeconds();
        telemetry_.lastDocumentsRequested = documentHashes.size();
        telemetry_.lastCellIdentity = cellIdentity;
    }

    std::string effectiveAlgorithm = topologyAlgorithm;
    std::string pulledArmId;
    {
        std::lock_guard<std::mutex> lock(tunerMutex_);
        if (tuner_ && tuner_->config().enabled) {
            const auto now = std::chrono::steady_clock::now();
            const std::size_t curDocCount = documentHashes.size();
            // Rebuild the engine arm grid when its identity changes. No-op
            // grids preserve MAB state across rebuilds.
            if (curDocCount > 0 && tuner_->rebuildArmGridForCorpusSize(curDocCount)) {
                spdlog::info("[TopologyManager] tuner arm grid resized for "
                             "corpus={} → {} arms",
                             curDocCount, tuner_->arms().size());
            }
            if (tuner_->canPullArm(now, tunerLastPullTime_, tunerLastDuration_, curDocCount,
                                   tunerLastPullDocCount_)) {
                if (auto arm = tuner_->selectArm()) {
                    pulledArmId = arm->id;
                    tunerCurrentArmId_ = arm->id;
                    tunerLastPullTime_ = now;
                    tunerLastPullDocCount_ = curDocCount;
                    if (!arm->engine.empty()) {
                        effectiveAlgorithm = arm->engine;
                    }
                    spdlog::info("[TopologyManager] tuner pulled arm '{}' (engine={})", arm->id,
                                 arm->engine);
                }
            }
        }
    }

    auto result = runRebuild(reason, dryRun, documentHashes, effectiveAlgorithm);
    if (result) {
        result.value().cellIdentity = cellIdentity;
    }
    if (!result) {
        spdlog::warn("[TopologyManager] rebuild failed (reason={}): {}", reason,
                     result.error().message);
        std::lock_guard<std::mutex> lock(telemetryMutex_);
        ++telemetry_.rebuildFailuresTotal;
        telemetry_.lastDurationMs =
            static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                           std::chrono::steady_clock::now() - startedAt)
                                           .count());
        return Result<RebuildStats>(result.error());
    }

    const auto& stats = result.value();
    {
        std::lock_guard<std::mutex> lock(telemetryMutex_);
        telemetry_.lastRunSucceeded = !stats.skipped;
        telemetry_.lastRunSkipped = stats.skipped;
        telemetry_.lastRunStored = stats.stored;
        telemetry_.lastRunFullRebuild = stats.fullRebuild;
        telemetry_.lastCompletedUnixSeconds = nowUnixSeconds();
        telemetry_.lastDurationMs =
            static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                           std::chrono::steady_clock::now() - startedAt)
                                           .count());
        telemetry_.lastSnapshotId = stats.snapshotId;
        telemetry_.lastAlgorithm = stats.algorithm;
        telemetry_.lastDocumentsRequested = stats.documentsRequested;
        telemetry_.lastDocumentsProcessed = stats.documentsProcessed;
        telemetry_.lastDocumentsMissingEmbeddings = stats.documentsMissingEmbeddings;
        telemetry_.lastDocumentsMissingGraphNodes = stats.documentsMissingGraphNodes;
        telemetry_.lastClustersBuilt = stats.clustersBuilt;
        telemetry_.lastMembershipsBuilt = stats.membershipsBuilt;
        telemetry_.lastDirtySeedCount = stats.dirtySeedCount;
        telemetry_.lastDirtyRegionDocs = stats.dirtyRegionDocs;
        telemetry_.lastCoalescedDirtySets = stats.coalescedDirtySets;
        telemetry_.lastFallbackFullRebuilds = stats.fallbackFullRebuilds;
        telemetry_.lastClusterSizeMax = stats.clusterSizeMax;
        telemetry_.lastClusterSizeP50 = stats.clusterSizeP50;
        telemetry_.lastClusterSizeP90 = stats.clusterSizeP90;
        telemetry_.lastSingletonCount = stats.singletonCount;
        telemetry_.lastOrphanDocCount = stats.orphanDocCount;
        telemetry_.lastSingletonRatio = stats.singletonRatio;
        telemetry_.lastGiantClusterRatio = stats.giantClusterRatio;
        telemetry_.lastClusterSizeGini = stats.clusterSizeGini;
        telemetry_.lastAvgIntraEdgeWeight = stats.avgIntraEdgeWeight;
    }
    if (stats.skipped) {
        spdlog::info(
            "[TopologyManager] rebuild skipped (reason={}, docs={}, missing_embeddings={}, "
            "missing_graph_nodes={}, issues={})",
            reason, stats.documentsProcessed, stats.documentsMissingEmbeddings,
            stats.documentsMissingGraphNodes, stats.issues.empty() ? 0 : stats.issues.size());
    } else {
        spdlog::info("[TopologyManager] rebuild complete (reason={}, algorithm={}, docs={}, "
                     "clusters={}, memberships={}, stored={}, snapshot={}, size_max={}, "
                     "size_p50={}, size_p90={}, singletons={}, giant_ratio={:.4f}, "
                     "gini={:.4f}, avg_intra_edge={:.4f})",
                     reason, stats.algorithm, stats.documentsProcessed, stats.clustersBuilt,
                     stats.membershipsBuilt, stats.stored ? 1 : 0, stats.snapshotId,
                     stats.clusterSizeMax, stats.clusterSizeP50, stats.clusterSizeP90,
                     stats.singletonCount, stats.giantClusterRatio, stats.clusterSizeGini,
                     stats.avgIntraEdgeWeight);
    }

    {
        std::lock_guard<std::mutex> lock(tunerMutex_);
        if (tuner_ && !tunerCurrentArmId_.empty()) {
            tunerLastDuration_ =
                std::chrono::milliseconds{static_cast<std::chrono::milliseconds::rep>(
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now() - startedAt)
                        .count())};
            const auto rewardMode = tuner_->config().rewardMode;
            if (rewardMode == TunerRewardMode::Geometric) {
                tuner_->observeRebuildStats(tunerCurrentArmId_, stats);
                const double reward = computeIntrinsicReward(stats, tuner_->config().weights);
                spdlog::info("[TopologyManager] tuner observed arm '{}' reward={:.4f} "
                             "(singleton={:.3f} giant={:.3f} gini={:.3f} intra={:.3f})",
                             tunerCurrentArmId_, reward, stats.singletonRatio,
                             stats.giantClusterRatio, stats.clusterSizeGini,
                             stats.avgIntraEdgeWeight);
            } else {
                // Phase H-TDA wiring fix: persistence now comes from the per-arm
                // cluster centroids computed inside runRebuild (not from a
                // sample of raw doc embeddings, which was corpus-constant).
                const double persistence = stats.clusterCentroidPersistence;
                const double scale = stats.clusterCentroidCount > 1
                                         ? static_cast<double>(stats.clusterCentroidCount - 1)
                                         : 1.0;
                tuner_->observeRebuildStatsWithPersistence(tunerCurrentArmId_, stats, persistence,
                                                           scale);
                const double geometric = computeIntrinsicReward(stats, tuner_->config().weights);
                const char* modeStr =
                    (rewardMode == TunerRewardMode::Persistence) ? "persistence" : "hybrid";
                spdlog::info("[TopologyManager] tuner observed arm '{}' mode={} "
                             "geometric={:.4f} persistence={:.4f} scale={:.1f} centroids={} "
                             "(singleton={:.3f} giant={:.3f})",
                             tunerCurrentArmId_, modeStr, geometric, persistence, scale,
                             stats.clusterCentroidCount, stats.singletonRatio,
                             stats.giantClusterRatio);
            }
            tunerCurrentArmId_.clear();
        }
    }

    return result;
}

Result<TopologyManager::RebuildStats>
TopologyManager::runRebuild(const std::string& reason, bool dryRun,
                            const std::vector<std::string>& documentHashes,
                            const std::string& topologyAlgorithm) {
    YAMS_ZONE_SCOPED_N("TopologyManager::runRebuild");
    ResourcePressureLevel pressureLevel = ResourcePressureLevel::Normal;
    if (shouldDeferRebuildForPressure(pressureLevel)) {
        spdlog::info("[topology] deferring rebuild before loadLatest under {} pressure (reason={})",
                     pressureLevelName(pressureLevel), reason);
        return makePressureDeferredStats(reason, dryRun, documentHashes.empty(), "pre_load",
                                         pressureLevel);
    }

    auto metadataRepo = deps_.getMetadataRepo();
    auto kgStore = deps_.getKgStore();
    auto vectorDb = deps_.getVectorDatabase();
    if (!metadataRepo || !kgStore || !vectorDb) {
        return Result<RebuildStats>(
            Error{ErrorCode::InvalidState,
                  "topology rebuild requires metadata, KG store, and vector database"});
    }

    auto metadataIface = std::static_pointer_cast<metadata::IMetadataRepository>(metadataRepo);
    topology::MetadataKgTopologyArtifactStore store(metadataIface, kgStore);
    auto extractor =
        std::make_shared<topology::TopologyInputExtractor>(metadataIface, kgStore, vectorDb);

    const std::string_view algorithmKey = topology::resolveFactoryKey(topologyAlgorithm);
    auto engine = topology::makeEngine(algorithmKey);
    if (algorithmKey != topologyAlgorithm) {
        spdlog::info("[topology] requested algorithm '{}' not registered; using '{}'",
                     topologyAlgorithm, algorithmKey);
    }

    std::optional<topology::TopologyArtifactBatch> latestBatch;
    {
        YAMS_ZONE_SCOPED_N("TopologyManager::loadLatest");
        auto latestResult = store.loadLatest();
        if (!latestResult) {
            return Result<RebuildStats>(latestResult.error());
        }
        latestBatch = std::move(latestResult.value());
    }

    // Incremental engines retain untouched prior clusters. A deleted member outside the
    // dirty region (or a deleted-only seed omitted by extraction) would otherwise survive
    // every retry. Rebuild the complete artifact from current metadata, not a filtered batch
    // with stale cluster representatives. This is not a substitute for store-time validation.
    bool replacingStaleSnapshot = false;
    if (latestBatch.has_value() && !documentHashes.empty()) {
        std::vector<std::string> priorHashes;
        priorHashes.reserve(latestBatch->memberships.size());
        for (const auto& membership : latestBatch->memberships) {
            priorHashes.push_back(membership.documentHash);
        }
        auto existingHashes = metadataRepo->getExistingDocumentHashes(priorHashes);
        if (!existingHashes) {
            return Result<RebuildStats>(existingHashes.error());
        }
        replacingStaleSnapshot =
            std::any_of(priorHashes.begin(), priorHashes.end(),
                        [&](const auto& hash) { return !existingHashes.value().contains(hash); });
    }

    // With no snapshot there is nothing to update: a dirty set covers only recent documents, and
    // building from it alone would publish a topology of those. This is a fresh store, or one
    // whose snapshot was removed (migration 47 drops snapshots too large to read).
    const bool noPriorSnapshot = !latestBatch.has_value() && !documentHashes.empty();
    std::vector<std::string> rebuildHashes =
        (replacingStaleSnapshot || noPriorSnapshot) ? std::vector<std::string>{} : documentHashes;
    topology::TopologyDirtyRegion dirtyRegion;
    bool widerRebuild = false;
    topology::TopologyExtractionStats seedExtractionStats;
    topology::TopologyUpdateStats updateStats;
    if (!rebuildHashes.empty()) {
        topology::TopologyExtractionConfig seedConfig;
        seedConfig.documentHashes = documentHashes;
        seedConfig.limit = static_cast<int>(documentHashes.size());
        seedConfig.maxNeighborsPerDocument = 32;
        seedConfig.includeEmbeddings = true;
        seedConfig.includeMetadata = false;
        seedConfig.requireEmbeddings = false;
        seedConfig.requireGraphNode = false;

        topology::TopologyBuildConfig regionConfig;
        regionConfig.mode = topology::TopologyBuildMode::Incremental;
        regionConfig.inputKind = topology::TopologyInputKind::Hybrid;
        regionConfig.reciprocalOnly = true;
        regionConfig.maxNeighborsPerDocument = seedConfig.maxNeighborsPerDocument;
        regionConfig.dirtyRegionExpansion = dirtyRegionExpansion();

        auto seedExtracted = extractor->extract(seedConfig, &seedExtractionStats);
        if (!seedExtracted) {
            return Result<RebuildStats>(seedExtracted.error());
        }

        if (latestBatch.has_value()) {
            auto dirtyRegionResult =
                engine->defineDirtyRegion(*latestBatch, seedExtracted.value(), regionConfig);
            if (!dirtyRegionResult) {
                return Result<RebuildStats>(dirtyRegionResult.error());
            }
            dirtyRegion = std::move(dirtyRegionResult.value());
            if (dirtyRegion.requiresWiderRebuild) {
                // The engine cannot update this region in place: it has no incremental path,
                // or the region exceeded its budget. Its update would cover only the region,
                // and publishing that would drop every document outside it. Rebuild the corpus.
                widerRebuild = true;
                rebuildHashes.clear();
            } else if (!dirtyRegion.expandedDocumentHashes.empty()) {
                rebuildHashes = dirtyRegion.expandedDocumentHashes;
            }
        }
    }

    topology::TopologyExtractionConfig extractionConfig;
    extractionConfig.documentHashes = rebuildHashes;
    extractionConfig.limit = rebuildHashes.empty() ? 0 : static_cast<int>(rebuildHashes.size());
    extractionConfig.maxNeighborsPerDocument = 32;
    extractionConfig.includeEmbeddings = true;
    extractionConfig.includeMetadata = true;
    extractionConfig.requireEmbeddings = true;
    extractionConfig.requireGraphNode = true;

    {
        std::lock_guard lock(featureCompositionMutex_);
        extractionConfig.featureComposition = featureComposition_;
    }

    topology::TopologyBuildConfig buildConfig;
    buildConfig.mode = topology::TopologyBuildMode::Approximate;
    buildConfig.inputKind = topology::TopologyInputKind::Hybrid;
    buildConfig.reciprocalOnly = true;
    buildConfig.maxNeighborsPerDocument = extractionConfig.maxNeighborsPerDocument;
    buildConfig.routingRepresentativeCount = routingRepresentativeCount();
    buildConfig.representativeRule = representativeRule();
    buildConfig.sgcHops = sgcHops();
    buildConfig.sgcNormalize = sgcNormalize();
    buildConfig.dirtyRegionExpansion = dirtyRegionExpansion();
    buildConfig.allowOverlap = boundarySpillEnabled_.load(std::memory_order_acquire);
    buildConfig.overlapLimit = boundarySpillLimit_.load(std::memory_order_acquire);
    buildConfig.overlapBoundaryDistanceRatio =
        boundarySpillDistanceRatio_.load(std::memory_order_acquire);
    buildConfig.overlapResidualPenalty =
        boundarySpillResidualPenalty_.load(std::memory_order_acquire);
    buildConfig.roadMaxPerCluster = roadMaxPerCluster();
    buildConfig.roadOrder = roadOrder();
    applyConstructionPurityDefaults(buildConfig);

    if (shouldDeferRebuildForPressure(pressureLevel)) {
        spdlog::info("[topology] deferring rebuild before extract under {} pressure (reason={})",
                     pressureLevelName(pressureLevel), reason);
        return makePressureDeferredStats(reason, dryRun,
                                         documentHashes.empty() || replacingStaleSnapshot ||
                                             widerRebuild || noPriorSnapshot,
                                         "extract", pressureLevel);
    }

    extractionConfig.shouldCancel = [&]() { return shouldDeferRebuildForPressure(pressureLevel); };

    topology::TopologyExtractionStats extractionStats;
    auto extracted = [&]() {
        YAMS_ZONE_SCOPED_N("TopologyManager::extractInputs");
        return extractor->extract(extractionConfig, &extractionStats);
    }();
    if (!extracted) {
        if (extracted.error().code == ErrorCode::OperationCancelled) {
            spdlog::info("[topology] deferring rebuild mid-extract under {} pressure (reason={})",
                         pressureLevelName(pressureLevel), reason);
            return makePressureDeferredStats(reason, dryRun,
                                             documentHashes.empty() || replacingStaleSnapshot ||
                                                 widerRebuild || noPriorSnapshot,
                                             "extract", pressureLevel);
        }
        return Result<RebuildStats>(extracted.error());
    }
    buildConfig.embeddingSpaceIdentity = extractionStats.embeddingSpaceIdentity;

    if (!documentHashes.empty() && !replacingStaleSnapshot && extracted.value().empty()) {
        RebuildStats skipped;
        skipped.skipped = true;
        skipped.dryRun = dryRun;
        skipped.fullRebuild = widerRebuild;
        skipped.reason = reason;
        skipped.documentsRequested = extractionStats.documentsRequested;
        skipped.documentsProcessed = 0;
        skipped.documentsMissingEmbeddings = extractionStats.documentsMissingEmbeddings;
        skipped.documentsMissingGraphNodes = extractionStats.documentsMissingGraphNodes;
        skipped.neighborEdgesScanned = extractionStats.neighborEdgesScanned;
        skipped.neighborsReturned = extractionStats.neighborsReturned;
        skipped.dirtySeedCount = seedExtractionStats.seedDocuments;
        skipped.dirtyRegionDocs = extractionStats.regionDocuments;
        skipped.issues.push_back(
            "dirty-region extraction returned no ready docs; deferring topology rebuild");
        return skipped;
    }

    if (shouldDeferRebuildForPressure(pressureLevel)) {
        spdlog::info(
            "[topology] deferring rebuild before artifact build under {} pressure (reason={})",
            pressureLevelName(pressureLevel), reason);
        return makePressureDeferredStats(reason, dryRun,
                                         documentHashes.empty() || replacingStaleSnapshot ||
                                             widerRebuild || noPriorSnapshot,
                                         "build", pressureLevel);
    }

    // True when the snapshot is built from the extracted documents alone, with nothing carried
    // over: an explicit full rebuild, or the first snapshot of a corpus even though that one is
    // requested by document hash.
    const bool builtFromExtractedOnly = !(latestBatch.has_value() && !rebuildHashes.empty());
    Result<topology::TopologyArtifactBatch> artifactResult = [&]() {
        YAMS_ZONE_SCOPED_N("TopologyManager::buildOrUpdateArtifacts");
        if (!builtFromExtractedOnly) {
            return engine->updateArtifacts(*latestBatch, extracted.value(), buildConfig,
                                           &updateStats);
        }
        return engine->buildArtifacts(extracted.value(), buildConfig);
    }();
    if (!artifactResult) {
        return Result<RebuildStats>(artifactResult.error());
    }

    auto& artifacts = artifactResult.value();
    if (artifacts.topologyEpoch == 0) {
        artifacts.topologyEpoch = latestBatch.has_value() ? latestBatch->topologyEpoch + 1 : 1;
    }
    YAMS_POSTCONDITION(artifacts.topologyEpoch > 0,
                       "topology rebuild must assign a positive topologyEpoch");
    YAMS_PLOT("Topology.DocsProcessed", extractionStats.documentsReturned);
    YAMS_PLOT("Topology.ClustersBuilt", artifacts.clusters.size());

    RebuildStats stats;
    stats.reason = reason;
    stats.dryRun = dryRun;
    stats.fullRebuild =
        documentHashes.empty() || replacingStaleSnapshot || widerRebuild || noPriorSnapshot;
    stats.snapshotId = artifacts.snapshotId;
    stats.algorithm = artifacts.algorithm;
    stats.documentsRequested = extractionStats.documentsRequested;
    stats.documentsProcessed = extractionStats.documentsReturned;
    stats.documentsMissingEmbeddings = extractionStats.documentsMissingEmbeddings;
    stats.documentsMissingGraphNodes = extractionStats.documentsMissingGraphNodes;
    stats.neighborEdgesScanned = extractionStats.neighborEdgesScanned;
    stats.neighborsReturned = extractionStats.neighborsReturned;
    stats.clustersBuilt = artifacts.clusters.size();
    stats.membershipsBuilt = artifacts.memberships.size();
    stats.dirtySeedCount = updateStats.dirtySeedCount > 0 ? updateStats.dirtySeedCount
                                                          : seedExtractionStats.seedDocuments;
    stats.dirtyRegionDocs = updateStats.dirtyRegionDocs > 0 ? updateStats.dirtyRegionDocs
                                                            : extractionStats.regionDocuments;
    stats.coalescedDirtySets = updateStats.coalescedDirtySets;
    stats.fallbackFullRebuilds =
        updateStats.fallbackFullRebuilds + ((replacingStaleSnapshot || widerRebuild) ? 1 : 0);
    if (replacingStaleSnapshot) {
        stats.dirtySeedCount = documentHashes.size();
    }

    if (!artifacts.clusters.empty()) {
        std::vector<std::size_t> sizes;
        sizes.reserve(artifacts.clusters.size());
        double cohesionSum = 0.0;
        std::size_t cohesionCount = 0;
        std::size_t totalMembers = 0;
        std::size_t singletons = 0;
        std::size_t maxSize = 0;
        for (const auto& cluster : artifacts.clusters) {
            const std::size_t sz =
                cluster.memberCount > 0 ? cluster.memberCount : cluster.memberDocumentHashes.size();
            sizes.push_back(sz);
            totalMembers += sz;
            if (sz == 1)
                ++singletons;
            if (sz > maxSize)
                maxSize = sz;
            if (cluster.cohesionScore > 0.0) {
                cohesionSum += cluster.cohesionScore;
                ++cohesionCount;
            }
        }
        std::sort(sizes.begin(), sizes.end());
        const auto pct = [&](double p) -> std::size_t {
            if (sizes.empty())
                return 0;
            const auto idx = std::min<std::size_t>(
                sizes.size() - 1,
                static_cast<std::size_t>(p * static_cast<double>((sizes.size() - 1))));
            return sizes[idx];
        };
        stats.clusterSizeMax = static_cast<std::uint64_t>(maxSize);
        stats.clusterSizeP50 = static_cast<std::uint64_t>(pct(0.5));
        stats.clusterSizeP90 = static_cast<std::uint64_t>(pct(0.9));
        stats.singletonCount = static_cast<std::uint64_t>(singletons);
        stats.singletonRatio =
            sizes.empty() ? 0.0
                          : static_cast<double>(singletons) / static_cast<double>(sizes.size());
        stats.giantClusterRatio =
            totalMembers > 0 ? static_cast<double>(maxSize) / static_cast<double>(totalMembers)
                             : 0.0;

        if (!sizes.empty()) {
            double cumulative = 0.0;
            double weightedSum = 0.0;
            for (std::size_t i = 0; i < sizes.size(); ++i) {
                cumulative += static_cast<double>(sizes[i]);
                weightedSum += static_cast<double>(i + 1) * static_cast<double>(sizes[i]);
            }
            if (cumulative > 0.0) {
                const double n = static_cast<double>(sizes.size());
                stats.clusterSizeGini =
                    std::clamp((2.0 * weightedSum) / (n * cumulative) - (n + 1.0) / n, 0.0, 1.0);
            }
        }
        stats.avgIntraEdgeWeight =
            cohesionCount > 0 ? cohesionSum / static_cast<double>(cohesionCount) : 0.0;

        // Phase H-TDA wiring fix: compute H_0 persistence on cluster
        // centroids. Each cluster's centroid is the mean of its members'
        // embeddings; the resulting centroid cloud varies per arm because
        // the clustering does. Skip clusters with < 2 members (singletons
        // would give a centroid == the doc itself, biasing toward dispersed
        // shapes regardless of arm).
        try {
            std::vector<std::vector<float>> centroids;
            centroids.reserve(artifacts.clusters.size());
            bool centroidDeferred = false;
            std::size_t clusterIdx = 0;
            for (const auto& cluster : artifacts.clusters) {
                if ((clusterIdx++ & 15U) == 0 && shouldDeferRebuildForPressure(pressureLevel)) {
                    centroidDeferred = true;
                    break;
                }
                if (cluster.memberDocumentHashes.size() < 2) {
                    continue;
                }
                std::vector<float> centroid;
                std::size_t accumCount = 0;
                for (const auto& hash : cluster.memberDocumentHashes) {
                    auto recs = vectorDb->getVectorsByDocument(hash);
                    if (recs.empty()) {
                        continue;
                    }
                    const auto& emb = recs.front().embedding;
                    if (emb.empty()) {
                        continue;
                    }
                    if (centroid.empty()) {
                        centroid.assign(emb.size(), 0.0F);
                    } else if (centroid.size() != emb.size()) {
                        continue;
                    }
                    for (std::size_t i = 0; i < emb.size(); ++i) {
                        centroid[i] += emb[i];
                    }
                    ++accumCount;
                }
                if (accumCount > 0 && !centroid.empty()) {
                    for (auto& v : centroid) {
                        v /= static_cast<float>(accumCount);
                    }
                    centroids.push_back(std::move(centroid));
                }
            }
            if (!centroidDeferred) {
                stats.clusterCentroidCount = centroids.size();
                if (centroids.size() >= 2) {
                    stats.clusterCentroidPersistence =
                        yams::search::computePersistenceH0(centroids);
                }
            }
        } catch (const std::exception& e) {
            spdlog::debug("[TopologyManager] centroid persistence failed: {}", e.what());
        }
    }

    const auto processed = static_cast<std::uint64_t>(extractionStats.documentsReturned);
    const auto membershipCount = static_cast<std::uint64_t>(artifacts.memberships.size());
    stats.orphanDocCount = processed > membershipCount ? processed - membershipCount : 0;

    stats.issues.push_back(std::string{"topology_algorithm="} + std::string{algorithmKey});

    if (replacingStaleSnapshot) {
        stats.issues.push_back("prior topology members are missing from metadata; rebuilding from "
                               "the current corpus");
    } else if (noPriorSnapshot) {
        stats.issues.push_back("no prior topology snapshot; rebuilding from the current corpus");
    } else if (!documentHashes.empty()) {
        if (widerRebuild) {
            stats.issues.push_back("incremental topology rebuild of " +
                                   std::to_string(documentHashes.size()) +
                                   " seed docs fell back to a full rebuild");
        } else {
            stats.issues.push_back("incremental topology rebuild expanded " +
                                   std::to_string(documentHashes.size()) + " seed docs to " +
                                   std::to_string(rebuildHashes.size()) + " docs");
        }
        stats.issues.push_back(
            std::string{"dirty-region expansion="} +
            (dirtyRegion.includedPriorClusterMembers ? "prior_cluster+" : "") +
            (dirtyRegion.includedSemanticNeighbors ? "neighbors" : "seeds_only"));
        if (dirtyRegion.requiresWiderRebuild) {
            stats.issues.push_back("dirty-region requested wider rebuild fallback");
        }
    }

    // A confirmed empty corpus must retire deleted members. Zero ready inputs alone is not
    // sufficient: live documents may still be awaiting embeddings or graph nodes.
    const bool replacingWithEmptyCorpus =
        replacingStaleSnapshot && extractionStats.documentsLoaded == 0;
    if (artifacts.memberships.empty() && !replacingWithEmptyCorpus) {
        stats.skipped = true;
        stats.issues.push_back(
            "topology rebuild produced no memberships; graph nodes or embeddings may be missing");
        return stats;
    }

    // Query-aware routing vectors, fitted before the snapshot is stored so they persist with
    // it. Only when the snapshot was built from the extracted documents alone, because the fit
    // needs every clustered document: an incremental update extracts just the changed ones, and
    // the clusters it leaves alone keep the vectors loaded with the previous snapshot.
    if (!dryRun && builtFromExtractedOnly && routeFitEnabled() && deps_.embedTexts) {
        const auto fitStart = std::chrono::steady_clock::now();
        std::vector<std::string> logged;
        if (const auto maxLogged = routeFitMaxLoggedQueries_.load(std::memory_order_acquire);
            maxLogged > 0) {
            auto recent = metadataRepo->getRecentSearches(static_cast<int>(
                std::min<std::size_t>(maxLogged, std::numeric_limits<int>::max())));
            if (recent) {
                logged.reserve(recent.value().size());
                for (auto& entry : recent.value()) {
                    logged.push_back(std::move(entry.query));
                }
            }
        }
        // Cold start: document titles, sampled evenly across the corpus.
        std::vector<std::string> titles;
        const auto maxGenerated = routeFitMaxGeneratedQueries_.load(std::memory_order_acquire);
        if (maxGenerated > 0) {
            for (const auto& document : extracted.value()) {
                if (const auto it = document.metadata.find("title");
                    it != document.metadata.end() && it->second.size() >= 8) {
                    titles.push_back(it->second);
                }
            }
            if (titles.size() > maxGenerated) {
                std::vector<std::string> sampled;
                sampled.reserve(maxGenerated);
                for (std::size_t i = 0; i < maxGenerated; ++i) {
                    sampled.push_back(std::move(titles[i * titles.size() / maxGenerated]));
                }
                titles = std::move(sampled);
            }
        }
        topology::RouteFitStageInput fitInput;
        fitInput.documents = extracted.value();
        fitInput.loggedQueries = logged;
        fitInput.generatedQueries = titles;
        fitInput.embed = deps_.embedTexts;
        topology::RouteFitOptions fitOptions;
        fitOptions.cancelled = [this] { return deps_.underPressure && deps_.underPressure(); };
        auto fitted = topology::runRouteFitStage(artifacts, fitInput, fitOptions);
        stats.routeFitMillis =
            static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                           std::chrono::steady_clock::now() - fitStart)
                                           .count());
        double centroidRecall = 0.0;
        double fittedRecall = 0.0;
        if (fitted) {
            centroidRecall = fitted.value().centroidHoldoutRecall;
            fittedRecall = fitted.value().fittedHoldoutRecall;
        }
        if (!fitted) {
            // The fit is optional: a failed or cancelled one leaves the snapshot on centroids.
            stats.routeFitSkipReason = fitted.error().code == ErrorCode::OperationCancelled
                                           ? "cancelled_under_pressure"
                                           : "error:" + fitted.error().message;
        } else {
            stats.routeFitAdopted = fitted.value().adopted;
            stats.routeFitClusters = fitted.value().fittedClusters;
            stats.routeFitQueries = fitted.value().queriesUsed;
            stats.routeFitSkipReason = fitted.value().skipReason;
        }
        spdlog::info("[TopologyManager] route fit: adopted={} clusters={} queries={} logged={} "
                     "titles={} holdout_recall {:.3f} -> {:.3f} in {} ms{}{}",
                     stats.routeFitAdopted, stats.routeFitClusters, stats.routeFitQueries,
                     logged.size(), titles.size(), centroidRecall, fittedRecall,
                     stats.routeFitMillis,
                     stats.routeFitSkipReason.empty() ? "" : " skipped=", stats.routeFitSkipReason);
    }

    if (!dryRun) {
        if (shouldDeferRebuildForPressure(pressureLevel)) {
            spdlog::info(
                "[topology] deferring rebuild before artifact store under {} pressure (reason={})",
                pressureLevelName(pressureLevel), reason);
            return makePressureDeferredStats(reason, dryRun, stats.fullRebuild, "store",
                                             pressureLevel);
        }
        auto storeResult = store.storeBatch(artifacts);
        if (!storeResult) {
            return Result<RebuildStats>(storeResult.error());
        }
        stats.stored = true;
        publishedEpoch_.store(artifacts.topologyEpoch, std::memory_order_release);
    }

    // An incremental request owns only its supplied seeds, even when recovery rebuilt the
    // whole corpus. Leave other/newly queued dirty hashes for the scheduler's next drain.
    if (stats.stored && stats.fullRebuild && documentHashes.empty()) {
        std::lock_guard<std::mutex> lock(dirtyMutex_);
        dirtyHashes_.clear();
        std::lock_guard<std::mutex> telemetryLock(telemetryMutex_);
        telemetry_.dirtySinceUnixMillis = 0;
    }

    return stats;
}

std::uint64_t TopologyManager::nowUnixSeconds() {
    YAMS_ZONE_SCOPED_N("TopologyMgr::nowUnixSeconds");
    return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::seconds>(
                                          std::chrono::system_clock::now().time_since_epoch())
                                          .count());
}

std::uint64_t TopologyManager::nowUnixMillis() {
    YAMS_ZONE_SCOPED_N("TopologyMgr::nowUnixMillis");
    return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                          std::chrono::system_clock::now().time_since_epoch())
                                          .count());
}

} // namespace yams::daemon
