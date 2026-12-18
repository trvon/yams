#pragma once

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace yams::search {

struct SearchParams {
    int limit = 100;
    int offset = 0;
    bool semanticOnly = false;
    std::vector<std::string> tags;
    bool matchAllTags = false;
    std::optional<std::string> mimeType;
    std::optional<std::string> extension;
    std::optional<int64_t> modifiedAfter;
    std::optional<int64_t> modifiedBefore;
    std::function<bool(std::string_view)> pathPredicate;
};

struct SearchEngineConfig {
    enum class CorpusProfile {
        CODE,
        PROSE,
        DOCS,
        MIXED,
        CUSTOM
    } corpusProfile = CorpusProfile::MIXED;

    [[nodiscard]] static constexpr const char*
    corpusProfileToString(CorpusProfile profile) noexcept {
        switch (profile) {
            case CorpusProfile::CODE:
                return "CODE";
            case CorpusProfile::PROSE:
                return "PROSE";
            case CorpusProfile::DOCS:
                return "DOCS";
            case CorpusProfile::MIXED:
                return "MIXED";
            case CorpusProfile::CUSTOM:
                return "CUSTOM";
        }
        return "MIXED";
    }

    enum class NavigationZoomLevel {
        Auto,
        Map,
        Neighborhood,
        Street,
    } zoomLevel = NavigationZoomLevel::Auto;

    [[nodiscard]] static constexpr const char*
    navigationZoomLevelToString(NavigationZoomLevel level) noexcept {
        switch (level) {
            case NavigationZoomLevel::Auto:
                return "AUTO";
            case NavigationZoomLevel::Map:
                return "MAP";
            case NavigationZoomLevel::Neighborhood:
                return "NEIGHBORHOOD";
            case NavigationZoomLevel::Street:
                return "STREET";
        }
        return "AUTO";
    }

    // xplan scifact + nfcorpus transfer gate (repeats=3): pure vector fusion at 0.30
    // reduced quality and added latency. Keep graph-vector evidence while making lexical the
    // primary product path; profile-specific configurations may still opt into pure vectors.
    float textWeight = 1.00f;
    float simeonTextWeight = 0.15f;
    float graphTextWeight = 0.12f;
    float pathTreeWeight = 0.08f;
    // Directory-structure prior for unscoped searches and selectivity-gated tag/dir filter
    // pushdown. Uses path_tree_nodes (plus optional path_tree_node_tags) to compute a
    // zero-inference IDF lexical prior over directory paths and explicit directory tags.
    // Self-gates OFF on flat corpora (< directoryPriorMinDirs distinct dirs and no explicit tags).
    bool enableDirectoryPrior = true;
    float directoryPriorWeight = 0.15f;
    size_t directoryPriorMinDirs = 4;
    bool enableSelectiveFilterPushdown = true;
    float kgWeight = 0.04f;
    float vectorWeight = 0.00f;
    float graphVectorWeight = 0.08f;
    float vectorOnlyPenalty = 0.8f;
    float vectorOnlyThreshold = 0.90f;
    bool enableStrongVectorOnlyRelief = false;
    float strongVectorOnlyMinScore = 0.97f;
    float strongVectorOnlyPenalty = 0.95f;
    size_t vectorOnlyNearMissReserve = 0;
    float vectorOnlyNearMissSlack = 0.05f;
    float vectorOnlyNearMissPenalty = 0.60f;
    float entityVectorWeight = 0.05f;
    float tagWeight = 0.05f;
    float metadataWeight = 0.05f;

    float conceptBoostWeight = 0.10f;
    float conceptMinConfidence = 0.40f;
    size_t conceptMaxCount = 6;
    float conceptMaxBoost = 0.25f;
    size_t conceptMaxScanResults = 200;
    bool waitForConceptExtraction = true;

    /// Controls which backend produces query-time concepts for entity matching
    /// and graph-based reranking. Fallback uses sub-phrase mining + IDF-weighted
    /// tokens (<1ms per query); GlinerWithFallback tries GLiNER first and falls
    /// back when GLiNER returns empty or times out.
    enum class ConceptExtractionBackend {
        Fallback,
        GlinerWithFallback,
    } conceptExtractionBackend = ConceptExtractionBackend::GlinerWithFallback;

    static const char* conceptExtractionBackendToString(ConceptExtractionBackend backend) noexcept {
        switch (backend) {
            case ConceptExtractionBackend::Fallback:
                return "Fallback";
            case ConceptExtractionBackend::GlinerWithFallback:
                return "GlinerWithFallback";
        }
        return "Fallback";
    }

    size_t maxResults = 100;
    float similarityThreshold = 0.0f;
    bool enableParallelExecution = true;
    std::chrono::milliseconds componentTimeout = std::chrono::milliseconds(0);

    bool tieredNarrowVectorSearch = false;
    size_t tieredMinCandidates = 10;
    size_t weakQueryMinTextHits = 3;
    // Compared with the top lexical hit's single-hit score, not its per-batch normalized score.
    // For FTS5 Text with divisor 25, 0.30 means bm25 <= -7.5; Simeon has its own raw score scale.
    float weakQueryMinTopTextScore = 0.30f;
    bool enableWeakQueryFanoutBoost = true;
    float weakQueryVectorFanoutMultiplier = 2.0f;
    float weakQueryEntityVectorFanoutMultiplier = 1.5f;

    enum class TopologyRoutingMode {
        Disabled,
        WeakQueryOnly,
        HybridAssist,
    } topologyRoutingMode = TopologyRoutingMode::HybridAssist;

    [[nodiscard]] static constexpr const char*
    topologyRoutingModeToString(TopologyRoutingMode mode) noexcept {
        switch (mode) {
            case TopologyRoutingMode::Disabled:
                return "disabled";
            case TopologyRoutingMode::WeakQueryOnly:
                return "weak_query_only";
            case TopologyRoutingMode::HybridAssist:
                return "hybrid_assist";
        }
        return "disabled";
    }

    /// How routed topology members interact with the global vector retriever.
    /// Augment query-scores routed members and unions novel documents with global vector results.
    /// Narrow restricts the vector leg to a certified route: Simeon PQ ranks the allowed set
    /// directly (allowed-set ANN) and other engines post-filter their bounded global results, both
    /// only once the observed route work is admitted, otherwise the global leg is returned. Vec0
    /// supports neither routed candidates nor allowed-set ANN and always falls back. Shadow records
    /// counterfactual route evidence while returning the unchanged global vector leg. RouteOnly
    /// runs only the routed candidate queries with no global fill and without the admission
    /// certificate; it is an evaluation arm gated by `allowUncertifiedRouteOnly` and downgrades to
    /// Shadow when the gate is closed.
    enum class TopologyVectorPolicy {
        Augment,
        Narrow,
        Shadow,
        RouteOnly,
    } topologyVectorPolicy = TopologyVectorPolicy::Shadow;

    [[nodiscard]] static constexpr const char*
    topologyVectorPolicyToString(TopologyVectorPolicy policy) noexcept {
        switch (policy) {
            case TopologyVectorPolicy::Augment:
                return "augment";
            case TopologyVectorPolicy::Narrow:
                return "narrow";
            case TopologyVectorPolicy::Shadow:
                return "shadow";
            case TopologyVectorPolicy::RouteOnly:
                return "route_only";
        }
        return "shadow";
    }

    /// Evaluation gate for TopologyVectorPolicy::RouteOnly (`search.evaluation.
    /// allow_uncertified_routes`). RouteOnly serves routed candidates whether or not the route is
    /// certified, so an operator must opt in explicitly; without the gate the policy downgrades to
    /// Shadow. Never set by corpus tuning.
    bool allowUncertifiedRouteOnly = false;

    enum class TopologyRouteScoringMode {
        Current,
        SizeWeighted,
        SeedCoverage,
    } topologyRouteScoringMode = TopologyRouteScoringMode::Current;

    [[nodiscard]] static constexpr const char*
    topologyRouteScoringModeToString(TopologyRouteScoringMode mode) noexcept {
        switch (mode) {
            case TopologyRouteScoringMode::Current:
                return "current";
            case TopologyRouteScoringMode::SizeWeighted:
                return "size_weighted";
            case TopologyRouteScoringMode::SeedCoverage:
                return "seed_coverage";
        }
        return "current";
    }

    /// Minimum and maximum cluster probes. Adaptive probing is disabled when
    /// topologyAdaptiveProbeScoreGap is zero, preserving fixed maxClusters behavior.
    size_t topologyMinClusters = 1;
    size_t topologyMaxClusters = 2;
    /// Highest-ranked lexical documents allowed to influence cluster routing.
    size_t topologyMaxSeedDocuments = 32;
    /// Maximum total dense representatives evaluated per cluster, including the centroid.
    /// Zero evaluates the complete representative cover stored in the topology snapshot.
    size_t topologyRoutingRepresentativeLimit = 0;
    /// Exact-score this many cached centroid-ANN candidates when the topology exceeds the limit.
    /// Sparse-vote clusters are always retained. Zero forces exhaustive centroid scoring.
    size_t topologyRoutingAnnCandidateLimit = 64;
    /// Shortlist this many centroids with 1-bit binary quantization before exact scoring.
    /// Zero disables explicit BQ routing (BQ still backs up a missing dense ANN index).
    size_t topologyRoutingBqCandidateLimit = 0;
    /// Leading coordinate prefix for the centroid BQ index. Only meaningful for
    /// Matryoshka-trained embeddings; zero uses the full dimension.
    size_t topologyRoutingBqPrefixDimension = 0;
    /// Rotation applied to centroids and queries before taking BQ sign bits. Fwht applies a
    /// fixed-seed randomized Hadamard rotation (rotate first, then take the prefix); None keeps
    /// raw-coordinate sign bits.
    enum class TopologyBqRotation {
        None,
        Fwht,
    } topologyRoutingBqRotation = TopologyBqRotation::None;

    [[nodiscard]] static constexpr const char*
    topologyBqRotationToString(TopologyBqRotation rotation) noexcept {
        switch (rotation) {
            case TopologyBqRotation::None:
                return "none";
            case TopologyBqRotation::Fwht:
                return "fwht";
        }
        return "none";
    }
    /// Include another cluster while its score remains this close to the best route.
    float topologyAdaptiveProbeScoreGap = 0.0f;
    /// Abstain from hard narrowing when the selected/excluded boundary is closer
    /// than this margin. Mixed-corpus calibration favors 0.20; zero disables abstention.
    float topologyNarrowMinBoundaryMargin = 0.20f;
    size_t topologyMaxDocs = 64;
    /// Road beam for RouteOnly and Augment (`search.topology.road_hops`): expand the selected
    /// route clusters this many hops along cluster roads, scoring each next cluster by road weight
    /// times centroid similarity to the query and keeping `topologyRoadBeamWidth` per hop. The
    /// road-expanded members are queried as extra routes beside the certificate; they never widen
    /// the certified allowed set, Narrow admission or the routing policy fingerprint. 0 (default)
    /// is off and leaves every stage byte-identical; the width is read only when hops > 0.
    size_t topologyRoadHops = 0;
    size_t topologyRoadBeamWidth = 4;
    /// Road walk for RouteOnly and Augment (`search.topology.road_walk_window`): around every
    /// routed hit (certified route hits and road-beam hits) take the members within this many
    /// positions along the hit's cluster walk order (`ClusterArtifact::orderedMembers`), bounded to
    /// the cluster, and score them as one extra routed query. Clusters without an order are counted
    /// and never walked. The walked documents never widen the certified allowed set, Narrow
    /// admission or the routing policy fingerprint. 0 (default) is off and leaves every stage
    /// byte-identical.
    size_t topologyRoadWalkWindow = 0;
    /// Maximum independently scored topology-expansion results returned to shadow/augment.
    /// Zero inherits the global vector result limit for backward-compatible product behavior.
    size_t topologyExpansionOutputLimit = 0;
    float topologyMedoidBoost = 0.05f;
    /// Maximum additive score evidence from an admitted topology membership.
    float topologyEvidenceWeight = 0.02f;
    float topologySparseDenseAlpha = 0.5f;
    float topologyMinRouteScore = 0.0f;

    /// Held-out, construction-specific miss-risk observation. An empty fingerprint or a zero
    /// observation count leaves route risk unavailable rather than treating it as zero loss.
    struct TopologyRouteRiskCalibration {
        std::string constructionFingerprint;
        std::string routingPolicyFingerprint;
        /// Identity of the held-out query dataset/split that produced these counts.
        std::string datasetIdentity;
        size_t calibrationQueries = 0;
        size_t protectedCandidates = 0;
        size_t missedProtectedCandidates = 0;
        size_t minCalibrationQueries = 1;
        size_t maxMissesPerThousand = 0;
        float minBoundaryMargin = 0.0f;
        size_t minSeedHits = 1;
    } topologyRouteRiskCalibration;

    /// Trial-route work budget. Every zero-valued limit means that the certificate is unavailable;
    /// it is not an unlimited budget.
    struct TopologyRouteWorkBudget {
        size_t maxRowsVisited = 0;
        size_t maxExactDistanceEvaluations = 0;
        size_t maxAnnCandidates = 0;
    } topologyRouteWorkBudget;

    /// Where topology candidates come from at search time.
    /// Clusters: seed → cluster router → member expansion (legacy).
    /// GraphNeighbors: seed → semantic_neighbor edges (no partition required).
    enum class TopologyExpansionSource {
        Clusters,
        GraphNeighbors,
    } topologyExpansionSource = TopologyExpansionSource::Clusters;

    /// Where the graph-rerank community signal comes from. ReciprocalEdges walks mutual
    /// semantic_neighbor edges among the rerank candidates on every query; TopologySnapshot reads
    /// co-membership from the resident topology snapshot (no per-query edge reads) and falls back
    /// to edges when no snapshot is loaded.
    enum class GraphCommunitySource {
        ReciprocalEdges,
        TopologySnapshot,
    } graphCommunitySource = GraphCommunitySource::ReciprocalEdges;

    /// Min edge weight for graph_neighbors expansion (search path).
    float topologyGraphNeighborMinScore = 0.25f;
    /// Prefer reciprocal semantic_neighbor edges when expanding graph neighbors.
    bool topologyGraphNeighborReciprocalOnly = true;
    /// Rank graph candidates by query-weighted seed support instead of raw seed-hit count.
    /// Default-off until the candidate-rescue ablation demonstrates transfer.
    bool topologyGraphWeightedSeedRanking = false;
    /// GraphNeighbors seed ANN k. 0 = off (product default); opt-in for experiments.
    size_t topologyGraphVectorSeedProbe = 0;

    [[nodiscard]] size_t
    resolvedTopologyExpansionOutputLimit(size_t globalVectorResultLimit) const noexcept {
        return topologyExpansionOutputLimit == 0 ? globalVectorResultLimit
                                                 : topologyExpansionOutputLimit;
    }

    enum class FusionStrategy {
        Rrf,          // Reciprocal Rank Fusion weighted by component weight + raw score factor
        ConvexMinMax, // Convex combination over per-query min-max normalized scores (Bruch et al.
                      // 2023)
    } fusionStrategy = FusionStrategy::Rrf;

    [[nodiscard]] static constexpr const char*
    fusionStrategyToString(FusionStrategy strategy) noexcept {
        switch (strategy) {
            case FusionStrategy::Rrf:
                return "rrf";
            case FusionStrategy::ConvexMinMax:
                return "convex_min_max";
        }
        return "rrf";
    }

    float rrfK = 12.0f;
    float bm25NormDivisor = 25.0f;

    enum class ChunkAggregation {
        MAX,
        SUM,
        TOP_K_AVG,
        WEIGHTED_TOP_K_AVG
    } chunkAggregation = ChunkAggregation::WEIGHTED_TOP_K_AVG;
    size_t chunkAggregationTopK = 3;
    float chunkAggregationWeightDecay = 0.6f;

    bool enableIntentAdaptiveWeighting = true;
    size_t lexicalFloorTopN = 0;
    std::optional<size_t> lexicalFloorTopNOverride;
    std::optional<float> vectorWeightOverride;
    float lexicalFloorBoost = 0.0f;
    bool enableLexicalTieBreak = false;
    float lexicalTieBreakEpsilon = 0.0f;
    size_t semanticRescueSlots = 0;
    float semanticRescueMinVectorScore = 0.0f;
    size_t fusionEvidenceRescueSlots = 0;
    float fusionEvidenceRescueMinScore = 0.0f;

    bool enableMultiVectorQuery = false;
    size_t multiVectorMaxPhrases = 3;
    float multiVectorScoreDecay = 0.85f;

    bool enableSubPhraseExpansion = false;
    size_t subPhraseExpansionMinHits = 5;
    float subPhraseExpansionPenalty = 0.70f;

    bool enableSubPhraseRescoring = false;
    float subPhraseScoringPenalty = 0.70f;

    bool enableGraphQueryExpansion = false;
    size_t graphExpansionMaxTerms = 8;
    size_t graphExpansionMaxSeeds = 6;
    size_t graphExpansionQueryNeighborK = 12;
    bool graphVectorRequireCorroboration = true;
    bool graphVectorRequireTextAnchoring = true;
    bool graphVectorRequireBaselineTextAnchoring = true;
    float graphExpansionFtsPenalty = 0.78f;
    float graphExpansionVectorPenalty = 0.82f;

    size_t textMaxResults = 300;
    size_t pathTreeMaxResults = 150;
    size_t kgMaxResults = 100;
    size_t vectorMaxResults = 150;
    size_t entityVectorMaxResults = 100;
    size_t tagMaxResults = 250;
    size_t metadataMaxResults = 200;

    bool includeDebugInfo = false;
    bool includeComponentTiming = false;

    bool enableReranking = true;
    size_t rerankTopK = 5;
    bool rerankReplaceScores = false;
    float rerankBlendWeight = 0.30f;
    float rerankScoreGapThreshold = 0.0f;
    size_t rerankSnippetMaxChars = 256;
    // Deep lexical rerank: blend z(fused) with z(full-document FTS5 bm25) over the fused top-N
    // before the cross rerank. 0 disables it.
    size_t lexicalRerankDepth = 20;
    float lexicalRerankWeight = 0.5f;
    std::optional<size_t> lexicalRerankDepthOverride;
    std::optional<float> lexicalRerankWeightOverride;
    // With a static embedding table loaded: rerank the fused top-N by
    // (1 - wl - ws) * z(fused) + wl * z(bm25) + ws * z(static cosine). 0 disables the static part.
    size_t staticRerankDepth = 50;
    float staticRerankLexicalWeight = 0.33f;
    float staticRerankWeight = 0.33f;
    size_t fusionCandidateLimit = 0;
    bool simeonRerankOuterMaxSim = false;

    bool enableGraphRerank = false;
    size_t graphRerankTopN = 25;
    float graphRerankWeight = 0.15f;
    float graphRerankMaxBoost = 0.20f;
    float graphRerankMinSignal = 0.01f;
    float graphCommunityWeight = 0.10f;
    bool graphUseQueryConcepts = true;

    size_t graphMaxNeighbors = 16;
    size_t graphMaxHops = 1;
    int graphScoringBudgetMs = 10;
    bool graphEnablePathEnumeration = false;

    float graphEntitySignalWeight = 0.40F;
    float graphStructuralSignalWeight = 0.20F;
    float graphCoverageSignalWeight = 0.20F;
    float graphPathSignalWeight = 0.10F;
    float graphCorroborationFloor = 0.35F;

    static SearchEngineConfig forProfile(CorpusProfile profile) {
        SearchEngineConfig config;
        config.corpusProfile = profile;

        switch (profile) {
            case CorpusProfile::CODE:
                config.textWeight = 0.40f;
                config.pathTreeWeight = 0.15f;
                config.kgWeight = 0.10f;
                config.vectorWeight = 0.10f;
                config.entityVectorWeight = 0.15f;
                config.tagWeight = 0.05f;
                config.metadataWeight = 0.05f;
                break;
            case CorpusProfile::PROSE:
                config.textWeight = 0.45f;
                config.pathTreeWeight = 0.10f;
                config.kgWeight = 0.05f;
                config.vectorWeight = 0.25f;
                config.entityVectorWeight = 0.00f;
                config.tagWeight = 0.10f;
                config.metadataWeight = 0.05f;
                break;
            case CorpusProfile::DOCS:
                config.textWeight = 0.40f;
                config.pathTreeWeight = 0.15f;
                config.kgWeight = 0.10f;
                config.vectorWeight = 0.20f;
                config.entityVectorWeight = 0.05f;
                config.tagWeight = 0.05f;
                config.metadataWeight = 0.05f;
                break;
            case CorpusProfile::MIXED:
            case CorpusProfile::CUSTOM:
            default:
                break;
        }

        return config;
    }

    static CorpusProfile
    detectProfile(const std::unordered_map<std::string, int64_t>& extensionCounts) {
        if (extensionCounts.empty()) {
            return CorpusProfile::MIXED;
        }

        static const std::unordered_set<std::string> codeExtensions = {
            ".py", ".cpp", ".c",   ".h",     ".hpp",  ".cc", ".cxx", ".rs",  ".go",
            ".js", ".ts",  ".jsx", ".tsx",   ".java", ".kt", ".rb",  ".cs",  ".swift",
            ".m",  ".mm",  ".php", ".scala", ".lua",  ".pl", ".sh",  ".bash"};
        static const std::unordered_set<std::string> proseExtensions = {
            ".md",  ".txt",  ".pdf", ".docx", ".doc", ".rtf",
            ".tex", ".html", ".htm", ".xml",  ".rst", ".adoc"};

        int64_t totalDocs = 0;
        int64_t codeDocs = 0;
        int64_t proseDocs = 0;

        for (const auto& [ext, count] : extensionCounts) {
            totalDocs += count;
            std::string lowerExt = ext;
            std::transform(lowerExt.begin(), lowerExt.end(), lowerExt.begin(), ::tolower);
            if (codeExtensions.count(lowerExt)) {
                codeDocs += count;
            } else if (proseExtensions.count(lowerExt)) {
                proseDocs += count;
            }
        }

        if (totalDocs == 0) {
            return CorpusProfile::MIXED;
        }

        const float codeRatio = static_cast<float>(codeDocs) / static_cast<float>(totalDocs);
        const float proseRatio = static_cast<float>(proseDocs) / static_cast<float>(totalDocs);
        constexpr float kDominantThreshold = 0.60f;
        constexpr float kSignificantThreshold = 0.30f;

        if (codeRatio >= kDominantThreshold) {
            return CorpusProfile::CODE;
        }
        if (proseRatio >= kDominantThreshold) {
            return CorpusProfile::PROSE;
        }
        if (codeRatio >= kSignificantThreshold && proseRatio >= kSignificantThreshold) {
            return CorpusProfile::DOCS;
        }
        return CorpusProfile::MIXED;
    }

    /// Bounded configuration for SearchEngine (Stage 1 lexical/vector + Stage 2
    /// corpus-adaptive / QPP convex fusion + optional Stage 3 top-K cross-rerank).
    /// Optional fields defer to CorpusAutoTuner when unset.
    struct V2Config {
        std::optional<float> proseLexicalWeight;
        std::optional<float> codeLexicalWeight;
        std::optional<float> simeonLexicalBlend;
        size_t candidateLimit = 100;
        bool enableSimeonLexical = true;
        bool enableVector = true;
        bool autoTuneFromCorpus = true;
        bool enableQppAlpha = true;
        std::optional<size_t> rerankTopK;
        std::optional<float> rerankBlend;
        bool enableLexicalTieBreak = true;
        float lexicalTieBreakEpsilon = 0.005f;
    } v2{};

    // Per-query simeon bandit arm selection. When non-empty, the lexical
    // pipeline calls SimeonLexicalBackend::scoreBanditRouted() with this
    // arm name instead of the default strategy/router-based scoring.
    // Training-free at inference: the arm name is selected by TunerMAB
    // from qrel-free proxy rewards. Empty = use existing scoring path.
    std::string simeonBanditArm;

    /// Reapply the operator-selected topology policy after corpus tuning.
    /// Topology routing is an execution policy, not a corpus-derived relevance
    /// weight, so tuning must not silently change the product default or an
    /// explicit override.
    void applyTopologyPolicyFrom(const SearchEngineConfig& source) {
        topologyRoutingMode = source.topologyRoutingMode;
        topologyVectorPolicy = source.topologyVectorPolicy;
        allowUncertifiedRouteOnly = source.allowUncertifiedRouteOnly;
        topologyRouteScoringMode = source.topologyRouteScoringMode;
        topologyMinClusters = source.topologyMinClusters;
        topologyMaxClusters = source.topologyMaxClusters;
        topologyMaxSeedDocuments = source.topologyMaxSeedDocuments;
        topologyRoutingRepresentativeLimit = source.topologyRoutingRepresentativeLimit;
        topologyRoutingAnnCandidateLimit = source.topologyRoutingAnnCandidateLimit;
        topologyRoutingBqCandidateLimit = source.topologyRoutingBqCandidateLimit;
        topologyRoutingBqPrefixDimension = source.topologyRoutingBqPrefixDimension;
        topologyRoutingBqRotation = source.topologyRoutingBqRotation;
        topologyAdaptiveProbeScoreGap = source.topologyAdaptiveProbeScoreGap;
        topologyNarrowMinBoundaryMargin = source.topologyNarrowMinBoundaryMargin;
        topologyMaxDocs = source.topologyMaxDocs;
        topologyRoadHops = source.topologyRoadHops;
        topologyRoadBeamWidth = source.topologyRoadBeamWidth;
        topologyRoadWalkWindow = source.topologyRoadWalkWindow;
        topologyExpansionOutputLimit = source.topologyExpansionOutputLimit;
        topologyMedoidBoost = source.topologyMedoidBoost;
        topologyEvidenceWeight = source.topologyEvidenceWeight;
        topologySparseDenseAlpha = source.topologySparseDenseAlpha;
        topologyMinRouteScore = source.topologyMinRouteScore;
        topologyRouteRiskCalibration = source.topologyRouteRiskCalibration;
        topologyRouteWorkBudget = source.topologyRouteWorkBudget;
        topologyExpansionSource = source.topologyExpansionSource;
        graphCommunitySource = source.graphCommunitySource;
        topologyGraphNeighborMinScore = source.topologyGraphNeighborMinScore;
        topologyGraphNeighborReciprocalOnly = source.topologyGraphNeighborReciprocalOnly;
        topologyGraphWeightedSeedRanking = source.topologyGraphWeightedSeedRanking;
        topologyGraphVectorSeedProbe = source.topologyGraphVectorSeedProbe;
    }

    /// Reapply operator-selected execution policies after a corpus tuner replaces relevance
    /// weights. These switches define which implementation runs and are not tuning outputs.
    void applyExecutionPolicyFrom(const SearchEngineConfig& source) {
        applyTopologyPolicyFrom(source);
        v2 = source.v2;
        fusionStrategy = source.fusionStrategy;
        if (source.rerankTopK != SearchEngineConfig{}.rerankTopK) {
            rerankTopK = source.rerankTopK;
        }
        rerankSnippetMaxChars = source.rerankSnippetMaxChars;
        if (source.lexicalFloorTopNOverride.has_value()) {
            lexicalFloorTopN = *source.lexicalFloorTopNOverride;
            lexicalFloorTopNOverride = source.lexicalFloorTopNOverride;
        }
        if (source.vectorWeightOverride.has_value()) {
            vectorWeight = *source.vectorWeightOverride;
            vectorWeightOverride = source.vectorWeightOverride;
        }
        if (source.lexicalRerankDepthOverride.has_value()) {
            lexicalRerankDepth = *source.lexicalRerankDepthOverride;
            lexicalRerankDepthOverride = source.lexicalRerankDepthOverride;
        }
        if (source.lexicalRerankWeightOverride.has_value()) {
            lexicalRerankWeight = *source.lexicalRerankWeightOverride;
            lexicalRerankWeightOverride = source.lexicalRerankWeightOverride;
        }
    }
};

} // namespace yams::search
