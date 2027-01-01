#pragma once

#include <yams/core/thread_annotations.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>
#include <yams/core/types.h>
#include <yams/topology/topology_input_extractor.h>

namespace yams::metadata {
class MetadataRepository;
class IMetadataRepository;
class KnowledgeGraphStore;
} // namespace yams::metadata

namespace yams::vector {
class VectorDatabase;
} // namespace yams::vector

namespace yams::daemon {

class TopologyTuner;

class TopologyManager {
public:
    struct RebuildStats {
        bool skipped{false};
        bool dryRun{false};
        bool fullRebuild{true};
        bool stored{false};
        std::string reason;
        std::string snapshotId;
        std::string algorithm;
        std::uint64_t documentsRequested{0};
        std::uint64_t documentsProcessed{0};
        std::uint64_t documentsMissingEmbeddings{0};
        std::uint64_t documentsMissingGraphNodes{0};
        std::uint64_t neighborEdgesScanned{0};
        std::uint64_t neighborsReturned{0};
        std::uint64_t clustersBuilt{0};
        std::uint64_t membershipsBuilt{0};
        std::uint64_t dirtySeedCount{0};
        std::uint64_t dirtyRegionDocs{0};
        std::uint64_t coalescedDirtySets{0};
        std::uint64_t fallbackFullRebuilds{0};
        std::uint64_t clusterSizeMax{0};
        std::uint64_t clusterSizeP50{0};
        std::uint64_t clusterSizeP90{0};
        std::uint64_t singletonCount{0};
        std::uint64_t orphanDocCount{0};
        double singletonRatio{0.0};
        double giantClusterRatio{0.0};
        double clusterSizeGini{0.0};
        double avgIntraEdgeWeight{0.0};
        // Phase H-TDA wiring fix: H_0 persistence computed on the cluster
        // centroids produced by this rebuild (not on raw doc embeddings).
        // Varies per arm because each clustering produces a different
        // centroid cloud. 0 means no valid centroids (e.g. one giant cluster
        // or all singletons → no MST edges between centroids).
        double clusterCentroidPersistence{0.0};
        std::size_t clusterCentroidCount{0};
        std::string cellIdentity;
        std::vector<std::string> issues;
        /// Route fit (`topology.route_fit`): whether fitted vectors were attached to the
        /// snapshot, how many clusters got one, and otherwise why not (empty when the fit is
        /// off or did not apply to this rebuild).
        bool routeFitAdopted{false};
        std::uint64_t routeFitClusters{0};
        std::uint64_t routeFitQueries{0};
        std::uint64_t routeFitMillis{0};
        std::string routeFitSkipReason;
        /// Non-empty when deferred under ResourceGovernor pressure, identifying the stage
        /// where execution yielded (e.g. "pre_load", "plan_scope", "extract", "build",
        /// "centroids", "route_fit", "store").
        std::string deferredStage;
    };

    struct TelemetrySnapshot {
        bool rebuildRunning{false};
        bool artifactsFresh{false};
        bool lastRunSucceeded{false};
        bool lastRunSkipped{false};
        bool lastRunFullRebuild{true};
        bool lastRunStored{false};
        std::uint64_t dirtyDocumentCount{0};
        std::uint64_t dirtySinceUnixMillis{0};
        std::uint64_t lastStartedUnixSeconds{0};
        std::uint64_t lastCompletedUnixSeconds{0};
        std::uint64_t lastSuccessAgeMs{0};
        std::uint64_t rebuildLagMs{0};
        std::uint64_t rebuildRunningAgeMs{0};
        std::uint64_t lastDurationMs{0};
        std::uint64_t rebuildsTotal{0};
        std::uint64_t rebuildFailuresTotal{0};
        std::uint64_t lastDocumentsRequested{0};
        std::uint64_t lastDocumentsProcessed{0};
        std::uint64_t lastDocumentsMissingEmbeddings{0};
        std::uint64_t lastDocumentsMissingGraphNodes{0};
        std::uint64_t lastClustersBuilt{0};
        std::uint64_t lastMembershipsBuilt{0};
        std::uint64_t lastDirtySeedCount{0};
        std::uint64_t lastDirtyRegionDocs{0};
        std::uint64_t lastCoalescedDirtySets{0};
        std::uint64_t lastFallbackFullRebuilds{0};
        std::uint64_t lastClusterSizeMax{0};
        std::uint64_t lastClusterSizeP50{0};
        std::uint64_t lastClusterSizeP90{0};
        std::uint64_t lastSingletonCount{0};
        std::uint64_t lastOrphanDocCount{0};
        double lastSingletonRatio{0.0};
        double lastGiantClusterRatio{0.0};
        double lastClusterSizeGini{0.0};
        double lastAvgIntraEdgeWeight{0.0};
        std::string lastReason;
        std::string lastSnapshotId;
        std::string lastAlgorithm;
        std::string lastCellIdentity;
    };

    struct Dependencies {
        std::function<std::shared_ptr<metadata::MetadataRepository>()> getMetadataRepo;
        std::function<std::shared_ptr<metadata::KnowledgeGraphStore>()> getKgStore;
        std::function<std::shared_ptr<vector::VectorDatabase>()> getVectorDatabase;
        /// Embeds query texts in the documents' embedding space. Optional: without it the
        /// route fit never runs.
        std::function<Result<std::vector<std::vector<float>>>(std::span<const std::string>)>
            embedTexts{};
        /// True while the host is under enough pressure that optional work should stop.
        /// Optional: without it the route fit runs to completion once started.
        std::function<bool()> underPressure{};
    };

    explicit TopologyManager(Dependencies deps);

    void markDirty(const std::string& hash);
    void markDirtyBatch(const std::vector<std::string>& hashes);

    [[nodiscard]] std::vector<std::string> getOverlayHashes(std::size_t limit = 64) const;

    [[nodiscard]] std::vector<std::string> drainDirtyHashes();
    void restoreDirtyHashes(const std::vector<std::string>& hashes);

    [[nodiscard]] bool hasDirtyHashes() const;

    [[nodiscard]] bool isRebuildInProgress() const {
        return rebuildRunning_.load(std::memory_order_acquire);
    }

    [[nodiscard]] std::uint64_t publishedEpoch() const {
        return publishedEpoch_.load(std::memory_order_acquire);
    }

    [[nodiscard]] bool tryScheduleRebuild();

    // Audit-fix #1: throttle between rebuild *completions*. Set the minimum
    // interval (ms) that must elapse between the end of one rebuild and the
    // start of the next. tryScheduleRebuild() returns false (without
    // claiming the schedule) if the throttle hasn't elapsed; dirty hashes
    // remain in the set and will be picked up by the next call that
    // succeeds. Default 0 = no throttle (current behavior).
    void setRebuildMinIntervalMs(std::int64_t millis) noexcept {
        rebuildMinIntervalMs_.store(millis, std::memory_order_release);
    }
    /// `topology.route_fit`: fit query-aware routing vectors on full rebuilds, from at most
    /// this many logged queries and this many document titles. Off by default.
    void setRouteFitPolicy(bool enabled, std::size_t maxLoggedQueries,
                           std::size_t maxGeneratedQueries) noexcept {
        routeFitEnabled_.store(enabled, std::memory_order_release);
        routeFitMaxLoggedQueries_.store(maxLoggedQueries, std::memory_order_release);
        routeFitMaxGeneratedQueries_.store(maxGeneratedQueries, std::memory_order_release);
    }
    [[nodiscard]] bool routeFitEnabled() const noexcept {
        return routeFitEnabled_.load(std::memory_order_acquire);
    }
    void setRoutingRepresentativeCount(std::size_t count) noexcept {
        routingRepresentativeCount_.store(std::max<std::size_t>(1, count),
                                          std::memory_order_release);
    }
    [[nodiscard]] std::size_t routingRepresentativeCount() const noexcept {
        return routingRepresentativeCount_.load(std::memory_order_acquire);
    }
    void setRepresentativeRule(topology::RepresentativeRule rule) noexcept {
        representativeRule_.store(rule, std::memory_order_release);
    }
    [[nodiscard]] topology::RepresentativeRule representativeRule() const noexcept {
        return representativeRule_.load(std::memory_order_acquire);
    }
    /// SGC smoothing before clustering. Hops are capped: repeated propagation over-smooths
    /// features toward the graph's stationary distribution.
    static constexpr std::size_t kMaxSgcHops = 4;
    void setSgcPolicy(std::size_t hops, bool normalize) noexcept {
        sgcHops_.store(std::min(hops, kMaxSgcHops), std::memory_order_release);
        sgcNormalize_.store(normalize, std::memory_order_release);
    }
    [[nodiscard]] std::size_t sgcHops() const noexcept {
        return sgcHops_.load(std::memory_order_acquire);
    }
    [[nodiscard]] bool sgcNormalize() const noexcept {
        return sgcNormalize_.load(std::memory_order_acquire);
    }
    /// How far an incremental rebuild grows its dirty region from the changed documents.
    void setDirtyRegionExpansion(topology::DirtyRegionExpansionMode mode) noexcept {
        dirtyRegionExpansion_.store(mode, std::memory_order_release);
    }
    [[nodiscard]] topology::DirtyRegionExpansionMode dirtyRegionExpansion() const noexcept {
        return dirtyRegionExpansion_.load(std::memory_order_acquire);
    }
    void setBoundarySpillPolicy(bool enabled, std::size_t limit, double distanceRatio,
                                double residualPenalty) noexcept {
        boundarySpillLimit_.store(limit, std::memory_order_release);
        boundarySpillDistanceRatio_.store(std::max(1.0, distanceRatio), std::memory_order_release);
        boundarySpillResidualPenalty_.store(std::max(0.0, residualPenalty),
                                            std::memory_order_release);
        boundarySpillEnabled_.store(enabled, std::memory_order_release);
    }
    [[nodiscard]] bool boundarySpillEnabled() const noexcept {
        return boundarySpillEnabled_.load(std::memory_order_acquire);
    }
    /// Cluster roads kept per cluster at build time; 0 (default) computes none.
    void setRoadMaxPerCluster(std::size_t maxPerCluster) noexcept {
        roadMaxPerCluster_.store(maxPerCluster, std::memory_order_release);
    }
    [[nodiscard]] std::size_t roadMaxPerCluster() const noexcept {
        return roadMaxPerCluster_.load(std::memory_order_acquire);
    }
    /// Walk order stored on every cluster at build time; None (default) stores none.
    void setRoadOrder(topology::RoadOrderKind order) noexcept {
        roadOrder_.store(order, std::memory_order_release);
    }
    [[nodiscard]] topology::RoadOrderKind roadOrder() const noexcept {
        return roadOrder_.load(std::memory_order_acquire);
    }
    void setFeatureComposition(topology::FeatureComposition composition) {
        std::lock_guard lock(featureCompositionMutex_);
        featureComposition_ = std::move(composition);
    }
    void clearScheduled();

    // Phase G: optional adaptive tuner. When set and enabled, each
    // rebuildArtifacts() call may pull a new engine arm (within cooldown)
    // before clustering runs.
    void setTopologyTuner(std::shared_ptr<TopologyTuner> tuner);

    [[nodiscard]] TelemetrySnapshot getTelemetrySnapshot() const;

    Result<RebuildStats> rebuildArtifacts(const std::string& reason, bool dryRun,
                                          const std::vector<std::string>& documentHashes,
                                          const std::string& topologyAlgorithm);

#if defined(YAMS_TESTING)
    /// Invoked immediately after each named rebuild phase completes (outside any lock) so
    /// unit tests can deterministically escalate ResourceGovernor pressure between phases.
    void testing_setAfterRebuildPhaseHook(std::function<void(std::string_view)> hook) {
        std::lock_guard<std::mutex> lock(testingHookMutex_);
        afterRebuildPhaseForTesting_ = std::move(hook);
    }
#endif

private:
    struct RebuildContext;
    struct RebuildScopePlan;
    struct RebuildExtractionResult;
    struct RebuildBuildResult;

    Result<RebuildStats> runRebuild(const std::string& reason, bool dryRun,
                                    const std::vector<std::string>& documentHashes,
                                    const std::string& topologyAlgorithm);

    Result<std::optional<RebuildStats>> planRebuildScope(RebuildContext& ctx,
                                                         RebuildScopePlan& planOut);
    Result<std::optional<RebuildStats>>
    extractRebuildInputs(RebuildContext& ctx, const RebuildScopePlan& scopePlan,
                         RebuildExtractionResult& extractionOut);
    Result<std::optional<RebuildStats>>
    buildRebuildArtifacts(RebuildContext& ctx, const RebuildScopePlan& scopePlan,
                          const RebuildExtractionResult& extraction, RebuildBuildResult& buildOut);
    Result<RebuildStats> commitAndFitArtifacts(RebuildContext& ctx,
                                               const RebuildExtractionResult& extraction,
                                               RebuildBuildResult& build);
    void notifyRebuildPhaseForTesting(std::string_view phase) const;

    static std::uint64_t nowUnixSeconds();
    static std::uint64_t nowUnixMillis();

    Dependencies deps_;

    mutable std::mutex dirtyMutex_;
    std::unordered_set<std::string> dirtyHashes_ YAMS_GUARDED_BY(dirtyMutex_);

    mutable std::mutex telemetryMutex_;
    TelemetrySnapshot telemetry_ YAMS_GUARDED_BY(telemetryMutex_);

    std::atomic<bool> rebuildRunning_{false};
    std::atomic<bool> rebuildScheduled_{false};
    // Audit-fix #1 state:
    std::atomic<std::int64_t> lastRebuildEndSteadyMillis_{0};
    std::atomic<std::int64_t> rebuildMinIntervalMs_{0};
    std::atomic<std::size_t> routingRepresentativeCount_{1};
    std::atomic<bool> routeFitEnabled_{false};
    std::atomic<std::size_t> routeFitMaxLoggedQueries_{4000};
    std::atomic<std::size_t> routeFitMaxGeneratedQueries_{2000};
    std::atomic<topology::RepresentativeRule> representativeRule_{
        topology::TopologyBuildConfig{}.representativeRule};
    std::atomic<std::size_t> sgcHops_{0};
    std::atomic<topology::DirtyRegionExpansionMode> dirtyRegionExpansion_{
        topology::TopologyBuildConfig{}.dirtyRegionExpansion};
    std::atomic<bool> sgcNormalize_{true};
    std::atomic<bool> boundarySpillEnabled_{false};
    std::atomic<std::size_t> boundarySpillLimit_{1};
    std::atomic<double> boundarySpillDistanceRatio_{1.05};
    std::atomic<double> boundarySpillResidualPenalty_{1.0};
    std::atomic<std::size_t> roadMaxPerCluster_{topology::TopologyBuildConfig{}.roadMaxPerCluster};
    std::atomic<topology::RoadOrderKind> roadOrder_{topology::TopologyBuildConfig{}.roadOrder};
    mutable std::mutex featureCompositionMutex_;
    topology::FeatureComposition featureComposition_ YAMS_GUARDED_BY(featureCompositionMutex_);
    std::atomic<bool> autoRebuildEnabled_{true};
    std::atomic<std::uint64_t> publishedEpoch_{0};
    // Tuner state (Phase G). Protected by tunerMutex_ since multiple
    // fields move together on each pull / observation.
    mutable std::mutex tunerMutex_;
    std::shared_ptr<TopologyTuner> tuner_ YAMS_GUARDED_BY(tunerMutex_);
    std::chrono::steady_clock::time_point tunerLastPullTime_ YAMS_GUARDED_BY(tunerMutex_){};
    std::chrono::milliseconds tunerLastDuration_ YAMS_GUARDED_BY(tunerMutex_){0};
    std::size_t tunerLastPullDocCount_ YAMS_GUARDED_BY(tunerMutex_){0};
    std::string tunerCurrentArmId_ YAMS_GUARDED_BY(tunerMutex_);
    // Always present so YAMS_TESTING does not alter TopologyManager's object layout.
    // Empty in production; only the setter above is test-gated.
    mutable std::mutex testingHookMutex_;
    std::function<void(std::string_view)>
        afterRebuildPhaseForTesting_ YAMS_GUARDED_BY(testingHookMutex_);
};

} // namespace yams::daemon
