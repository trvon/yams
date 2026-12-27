// Copyright 2025 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <cstdint>
#include <filesystem>
#include <map>
#include <optional>
#include <string>
#include <vector>

// pi-lens-ignore: fatal error
#include <yams/daemon/components/TuningConfig.h>
#include <yams/topology/topology_artifacts.h>
#include <yams/vector/document_chunker.h>

namespace yams::daemon {

struct DaemonConfig; // Forward declaration

/// Runtime operational knobs for the embedding pipeline. Compatibility env overlays are
/// resolved once with the embedding identity instead of being re-read at each call site.
struct EmbeddingRuntimePolicy {
    std::optional<std::string> backend;
    std::optional<std::string> preferredModel;
    std::optional<std::size_t> batchSize;
    std::optional<std::size_t> batchTarget;
    std::optional<std::uint64_t> repairLockTimeoutMs;
};

enum class EmbeddingDimensionSource {
    Unresolved,
    ExistingDatabase,
    Sentinel,
    Config,
    Environment,
    ModelConfig,
    ModelName,
};

/**
 * @brief Immutable-by-convention effective embedding configuration snapshot.
 *
 * Produced from one config file parse and one environment snapshot. Consumers should retain
 * this value for their lifecycle instead of re-reading ambient configuration.
 */
struct ResolvedEmbeddingConfig {
    std::string backend;
    std::string preferredModel;
    bool isTrainingFree{false};
    bool preloadOnStartup{false};
    std::optional<std::size_t> dimension;
    EmbeddingDimensionSource dimensionSource{EmbeddingDimensionSource::Unresolved};
    EmbeddingRuntimePolicy runtime;
    std::filesystem::path effectiveConfigPath;
    std::map<std::string, std::string> provenance;
    std::string policyIdentity;
    std::vector<std::string> warnings;
};

/**
 * @brief Static utility class for configuration resolution and parsing.
 *
 * Extracted from ServiceManager (PBI-088) to centralize config-related helpers.
 * All methods are static and thread-safe.
 *
 * ## Responsibilities
 * - Resolve default config file paths (XDG, HOME, env overrides)
 * - Parse simple TOML files into flat key-value maps
 * - Environment variable helpers (truthy checks)
 * - Vector sentinel file I/O
 * - Embedding dimension detection
 */
class ConfigResolver {
public:
    using ConfigSection = std::map<std::string, std::string>;
    using ConfigSections = std::map<std::string, ConfigSection>;

    struct EmbeddingSelectionPolicy {
        enum class Strategy { Ranked, IntroHeadings };
        enum class Mode { Full, Budgeted, Adaptive };
        Strategy strategy{Strategy::Ranked};
        Mode mode{Mode::Budgeted};
        std::size_t maxChunksPerDoc{8};
        std::size_t maxCharsPerDoc{24000};
        double headingBoost{1.25};
        double introBoost{0.75};
        // When false, ingestion still generates/stores embeddings but defers
        // semantic-neighbor KG maintenance to an explicit corpus-wide rebuild.
        bool updateSemanticGraphDuringIngest{true};
    };

    struct EmbeddingChunkingPolicy {
        yams::vector::ChunkingStrategy strategy{yams::vector::ChunkingStrategy::PARAGRAPH_BASED};
        yams::vector::ChunkingConfig config{};
        bool overridden{false};
    };

    struct EmbeddingDispatchPolicy {
        EmbeddingSelectionPolicy selection{};
        EmbeddingChunkingPolicy chunking{};
    };

    /// `[search.query_log]`: a local record of search queries, kept in the metadata store, that
    /// query-aware components (for example fitted topology routing) can learn from. Nothing
    /// leaves the machine.
    struct QueryLogPolicy {
        bool enabled{true};
        /// Largest accepted `max_entries`.
        static constexpr std::size_t kMaxEntriesLimit = 10'000'000;
        /// Newest queries retained; older rows are deleted as new ones arrive.
        std::size_t maxEntries{20000};
        /// Rows SearchService should keep: zero when disabled.
        [[nodiscard]] std::size_t effectiveMaxEntries() const noexcept {
            return enabled ? maxEntries : 0;
        }
    };

    struct TopologyRoutingPolicy {
        std::optional<std::string> mode;
        // augment | narrow | shadow | route_only
        std::optional<std::string> vectorPolicy;
        /// search.evaluation.allow_uncertified_routes: lets route_only serve uncertified routes.
        std::optional<bool> allowUncertifiedRouteOnly;
        std::optional<bool> enableWeakQueryRouting;
        std::optional<std::size_t> minClusters;
        std::optional<std::size_t> maxClusters;
        std::optional<std::size_t> maxSeedDocuments;
        std::optional<std::size_t> representativeLimit;
        std::optional<std::size_t> annCandidateLimit;
        std::optional<std::size_t> bqCandidateLimit;
        std::optional<std::size_t> bqPrefixDimension;
        /// none | fwht
        std::optional<std::string> bqRotation;
        // reciprocal_edges | topology_snapshot: source of the graph-rerank community signal.
        std::optional<std::string> graphCommunitySource;
        std::optional<float> adaptiveProbeScoreGap;
        std::optional<float> narrowMinBoundaryMargin;
        std::optional<std::size_t> maxDocs;
        /// `search.topology.road_hops` / `road_beam_width`: road beam for route_only and augment.
        /// Unset or 0 hops is off; the width is read only when hops > 0.
        std::optional<std::size_t> roadHops;
        std::optional<std::size_t> roadBeamWidth;
        /// `search.topology.road_walk_window`: positions walked on each side of a routed hit along
        /// its cluster's walk order (route_only and augment). Unset or 0 is off.
        std::optional<std::size_t> roadWalkWindow;
        std::optional<std::size_t> expansionOutputLimit;
        std::optional<float> medoidBoost;
        std::optional<float> evidenceWeight;
        std::optional<std::string> routeScoring;
        std::optional<float> sparseDenseAlpha;
        std::optional<float> minRouteScore;
        std::optional<std::string> routeCalibrationFingerprint;
        std::optional<std::string> routeCalibrationPolicyFingerprint;
        std::optional<std::string> routeCalibrationDatasetIdentity;
        std::optional<std::size_t> routeCalibrationQueries;
        std::optional<std::size_t> routeCalibrationProtectedCandidates;
        std::optional<std::size_t> routeCalibrationMissedProtectedCandidates;
        std::optional<std::size_t> routeMinCalibrationQueries;
        std::optional<std::size_t> routeMaxMissesPerThousand;
        std::optional<float> routeCalibrationMinBoundaryMargin;
        std::optional<std::size_t> routeCalibrationMinSeedHits;
        std::optional<std::size_t> routeWorkMaxRowsVisited;
        std::optional<std::size_t> routeWorkMaxExactDistanceEvaluations;
        std::optional<std::size_t> routeWorkMaxAnnCandidates;
        // clusters | graph_neighbors
        std::optional<std::string> expansionSource;
        std::optional<float> graphNeighborMinScore;
        std::optional<bool> graphNeighborReciprocalOnly;
        std::optional<bool> graphWeightedSeedRanking;
        /// GraphNeighbors seed ANN k; 0 disables (Tier-1 seeds only).
        std::optional<std::size_t> graphVectorSeedProbe;
        std::optional<float> rrfK;
        // rrf | convex_min_max
        std::optional<std::string> fusionStrategy;
        std::optional<std::size_t> rerankTopK;
        std::optional<std::size_t> rerankSnippetMaxChars;
        std::optional<std::size_t> lexicalFloorTopN;
        std::optional<float> vectorWeight;
        std::optional<std::size_t> lexicalRerankDepth;
        std::optional<float> lexicalRerankWeight;
        std::optional<float> v2ProseLexicalWeight;
        std::optional<float> v2CodeLexicalWeight;
        std::optional<float> v2SimeonLexicalBlend;
        std::optional<std::size_t> v2CandidateLimit;
        std::optional<bool> v2EnableSimeonLexical;
        std::optional<bool> v2EnableVector;
        std::optional<bool> v2AutoTuneFromCorpus;
        std::optional<bool> v2EnableQppAlpha;
        std::optional<std::size_t> v2RerankTopK;
        std::optional<float> v2RerankBlend;
        std::optional<bool> enableDirectoryPrior;
        std::optional<float> directoryPriorWeight;
        std::optional<std::size_t> directoryPriorMinDirs;
        std::optional<bool> enableSelectiveFilterPushdown;
    };

    struct TopologyEnginePolicy {
        std::optional<std::string> engine;
        std::optional<std::size_t> routingRepresentativeCount;
        /// `topology.route_fit.enabled`: fit query-aware routing vectors on full rebuilds.
        /// Unset keeps it off.
        std::optional<bool> routeFitEnabled;
        /// `topology.route_fit.max_logged_queries` / `max_generated_queries`: training set
        /// bounds. Unset keeps the manager's defaults.
        std::optional<std::size_t> routeFitMaxLoggedQueries;
        std::optional<std::size_t> routeFitMaxGeneratedQueries;
        /// `topology.representative_rule` = degree|medoid. Unset keeps Degree.
        std::optional<topology::RepresentativeRule> representativeRule;
        /// SGC feature-smoothing hops before clustering (0 disables).
        std::optional<std::size_t> sgcHops;
        std::optional<bool> sgcNormalize;
        std::optional<bool> boundarySpillEnabled;
        std::optional<std::size_t> boundarySpillLimit;
        std::optional<double> boundarySpillDistanceRatio;
        std::optional<double> boundarySpillResidualPenalty;
        /// `topology.road_max_per_cluster`: cluster roads kept per cluster at build time. Unset
        /// or 0 computes no roads.
        std::optional<std::size_t> roadMaxPerCluster;
        /// `topology.road_order` = none|time|session|similarity_chain: walk order stored on every
        /// cluster at build time. Unset keeps None (no order).
        std::optional<topology::RoadOrderKind> roadOrder;
        std::optional<bool> featureEntityFusion;
        std::optional<std::size_t> featureEntitySignatureK;
        std::optional<float> featureEntityFusionAlpha;
        std::optional<float> featureEntityMinConfidence;
        std::optional<bool> featureMatryoshkaCoarseView;
        std::optional<std::size_t> featureMatryoshkaTargetDim;
        std::optional<bool> featureMinHashSketch;
        std::optional<std::size_t> featureMinHashSketchDim;
        std::optional<float> featureMinHashAlpha;
        /// `topology.dirty_region_expansion`: how far an incremental rebuild grows from its
        /// changed documents. Unset keeps the engine default (prior cluster + neighbors).
        std::optional<topology::DirtyRegionExpansionMode> dirtyRegionExpansion;
    };

    // Per-corpus adaptive tuner for the topology layer (Phase G). Disabled
    // by default; opt-in via [topology.tuner] in TOML. Reward weights default
    // to the Phase G plan values when not overridden.
    struct TopologyTunerPolicy {
        std::optional<bool> enabled;
        std::optional<std::uint32_t> cooldownMinutes;
        std::optional<std::size_t> docCountDelta;
        std::optional<double> rewardAlphaSingleton;
        std::optional<double> rewardBetaGiantCluster;
        std::optional<double> rewardGammaGiniDeviation;
        std::optional<double> rewardDeltaIntraEdge;
        // Phase H-TDA: reward mode. "geometric" (default) | "persistence" | "hybrid"
        std::optional<std::string> rewardMode;
        // Sample size for persistence computation (default 512). Higher → more
        // stable signal but O(n^2) cost growth.
        std::optional<std::size_t> persistenceSampleSize;
    };

    /// Compatibility shape retained for external consumers. Startup tuning uses ConfigSections.
    struct PostIngestCaps {
        std::optional<std::uint32_t> totalConcurrent;
        std::optional<std::uint32_t> embedConcurrent;
        std::optional<std::uint32_t> extractionConcurrent;
        std::optional<std::uint32_t> kgConcurrent;
        std::optional<std::uint32_t> entityConcurrent;
        std::optional<std::uint32_t> titleConcurrent;
        std::optional<std::uint32_t> batchSize;
    };

    struct WriteCoordinatorTuning {
        std::optional<bool> kgDedupEnabled;
        std::optional<std::uint32_t> kgDedupMaxEdges;
    };

    struct SimeonEncoderPolicy {
        std::optional<std::string> encoderProfile;
        std::optional<std::string> ngramMode;
        std::optional<std::uint32_t> ngramMin;
        std::optional<std::uint32_t> ngramMax;
        std::optional<std::uint32_t> sketchDim;
        std::optional<std::uint32_t> outputDim;
        std::optional<std::string> projection;
        std::optional<bool> l2Normalize;
        std::optional<std::uint32_t> pqBytes;
        // encoder_profile = "static": SMSTAT01 table path (embeddings.simeon.static_table).
        std::optional<std::string> staticTable;
    };

    struct SimeonBm25Policy {
        std::optional<bool> enabled;
        std::optional<std::string> variant;
        std::optional<float> subwordGamma;
        std::optional<std::size_t> maxCorpusDocs;
        std::optional<std::size_t> maxCorpusBytes;
        std::optional<std::size_t> buildDocChunkBytes;
        std::optional<std::size_t> buildDocMaxChunks;
        std::optional<bool> fragmentGeometryEnabled;
        std::optional<std::string> fragmentGeometryEncoderProfile;
        std::optional<std::size_t> fragmentGeometryMaxDocs;
        std::optional<std::size_t> fragmentGeometryMaxCorpusBytes;
        std::optional<std::size_t> fragmentGeometryPmiSampleDocs;
        std::optional<std::size_t> fragmentGeometryPmiSampleBytes;
        // Per-query router over {Atire, SabSmooth}. When enabled, the
        // backend builds both indexes and dispatches via simeon::QueryRouter
        // using `routerPreset`. Recognized presets: "passE_scq0_clar3"
        // (default — best BEIR result from simeon bench), "off" (disable).
        std::optional<bool> routerEnabled;
        std::optional<std::string> routerPreset;
        std::optional<bool> strategyRouterEnabled;
        std::optional<bool> conceptMiningEnabled;
    };

    struct RerankerBackendPolicy {
        std::optional<std::string> backend;
        std::optional<bool> simeonOuterMaxSim;
    };

    struct InstrumentationPolicy {
        std::string profile{"auto"};
        bool memoryProfileActive{false};
        bool suppressAutoRepair{false};
        bool suppressSimeonLexicalBuild{false};
        bool suppressVectorIndexBuild{false};
        std::uint64_t mslStackLogWarnBytes{2ULL * 1024ULL * 1024ULL * 1024ULL};
    };

    /// Installed compatibility name for the shared runtime portion of the effective snapshot.
    using EmbeddingRuntimePolicy = yams::daemon::EmbeddingRuntimePolicy;

    ConfigResolver() = delete; // Static-only class

    /**
     * Resolve and apply daemon runtime tuning from parsed TOML sections.
     *
     * This is the single startup/reload path for TuneAdvisor, controller,
     * ingest, post-ingest, and gradient-limiter settings. Unspecified controller
     * values are preserved from @p base.
     */
    static TuningConfig applyRuntimeTuning(const ConfigSections& sections, TuningConfig base);

    /// Apply the canonical [search].automatic_rebuilds startup policy. Compatibility environment
    /// is resolved later only when this typed value remains absent.
    static void applySearchMaintenance(const ConfigSections& sections, DaemonConfig& config);

    /// Resolve whether the daemon binary enables a model provider and loads plugins.
    ///
    /// Both default to on, matching the config that `yams init` and config migration write, so a
    /// hand-written config that omits the keys still gets embeddings. `[daemon] enable` and
    /// `[daemon] auto_load_plugins` override the defaults, `[embeddings] enable = false` turns
    /// both off, and @p pluginsDisabledByFlag (--no-plugins) always turns plugin loading off.
    static void applyEmbeddingProviderPolicy(const ConfigSections& sections,
                                             bool pluginsDisabledByFlag, DaemonConfig& config);

    /// Apply [storage.disk_pressure] without environment overlays. Returns false when an
    /// explicitly supplied policy is invalid; config remains unchanged on failure.
    static bool applyStorageDiskPressure(const ConfigSections& sections, DaemonConfig& config);

    /// Apply opt-in [storage] packed-storage settings (packed_enabled, pack_max_object_bytes,
    /// pack_segment_bytes). Returns false when an explicitly supplied value is invalid.
    static bool applyStoragePacked(const ConfigSections& sections, DaemonConfig& config);
    static void resolveStoragePackedPolicy(DaemonConfig& config);

    /// Apply [daemon.maintenance] (idle repair-service maintenance). Invalid values are
    /// logged and leave the default in place; maintenance is never a reason to refuse startup.
    static void applyDaemonMaintenance(const ConfigSections& sections, DaemonConfig& config);

    /// Resolve the opt-in [memory_sync] policy once from typed TOML sections.
    /// Returns false when an explicitly enabled policy is invalid.
    static bool applyMemorySync(const ConfigSections& sections, DaemonConfig& config);

    /**
     * @brief Check if an environment variable value is "truthy".
     *
     * Returns true only for 1, true, yes, or on (case-insensitive). Unknown values are false;
     * callers that need to preserve a typed default should use config::read_env_bool().
     *
     * @param value Environment variable value (may be nullptr)
     * @return true if value is truthy, false otherwise
     */
    static bool envTruthy(const char* value);

    /// Resolve the effective plugin-directory strict mode. A non-empty
    /// YAMS_PLUGIN_DIR_STRICT compatibility overlay takes precedence over typed config.
    static bool resolvePluginDirStrict(bool configuredStrict);

    /**
     * @brief Resolve the default config file path.
     *
     * Search order:
     * 1. Existing YAMS_CONFIG_PATH compatibility override
     * 2. YAMS_CONFIG canonical environment override
     * 3. Platform config default from yams::config::get_config_path()
     *
     * @return Path to config file if found, empty path otherwise
     */
    static std::filesystem::path resolveDefaultConfigPath();

    /**
     * @brief Read embedding dimension from vector database.
     *
     * Opens the sqlite-vec database and reads stored embedding dimension.
     *
     * @param dbPath Path to vectors.db
     * @return Dimension if found and > 0, nullopt otherwise
     */
    static std::optional<size_t> readDbEmbeddingDim(const std::filesystem::path& dbPath);

    /// A stored embedding-space identity (vectors.model_id) other than `identity`, if any row has
    /// one. Two seeks on idx_vectors_model, so it stays cheap on large stores.
    static std::optional<std::string>
    readDbForeignEmbeddingSpace(const std::filesystem::path& dbPath, const std::string& identity);

    /**
     * @brief Read embedding dimension from sentinel file.
     *
     * Reads from dataDir/vectors_sentinel.json.
     *
     * @param dataDir Data directory containing sentinel file
     * @return Dimension if found and > 0, nullopt otherwise
     */
    static std::optional<size_t> readVectorSentinelDim(const std::filesystem::path& dataDir);

    /**
     * @brief Resolve embedding backend selection.
     *
     * Priority:
     *   1. YAMS_EMBED_BACKEND environment variable (highest)
     *   2. `embeddings.backend` key in TOML config
     *   3. defaultValue fallback
     *
     * Recognized values: "auto", "daemon", "simeon", "onnxruntime", "mock".
     * "auto" means: let PluginManager pick ABI plugin first, fall back to any
     * registered in-process provider.
     * "onnxruntime" means: prefer the bundled ONNX Runtime model_provider plugin.
     *
     * @param defaultValue Value returned when neither env nor TOML is set.
     * @return Lower-cased backend name.
     */
    static std::string resolveEmbeddingBackend(const std::string& defaultValue = "simeon");

    /**
     * @brief Write vector sentinel file with dimension and schema info.
     *
     * Creates dataDir/vectors_sentinel.json with embedding metadata.
     *
     * @param dataDir Data directory for sentinel file
     * @param dim Embedding dimension
     * @param tableName Table name (for documentation)
     * @param schemaVersion Schema version
     */
    static void writeVectorSentinel(const std::filesystem::path& dataDir, size_t dim,
                                    const std::string& tableName, int schemaVersion);

    /**
     * @brief Resolve the preferred embedding model name from env/config/data dir.
     *
     * Precedence:
     * 1. Environment variable YAMS_PREFERRED_MODEL (if non-empty)
     * 2. Config file key embeddings.preferred_model
     * 3. First entry in daemon.models.preload_models (if present)
     * 4. First model found under resolvedDataDir/models (if any)
     *
     * @param config Daemon configuration (used for config file path)
     * @param resolvedDataDir Data directory resolved by the daemon (for auto-detect)
     * @return Preferred model name or empty string if none found
     */
    static std::string resolvePreferredModel(const DaemonConfig& config,
                                             const std::filesystem::path& resolvedDataDir);

    /**
     * @brief Resolve and cross-validate backend + preferred model in one call.
     *
     * Avoids the consistency bug of calling resolveEmbeddingBackend() and
     * resolvePreferredModel() separately (which can read from different
     * config files). Validates the pair and emits warnings for:
     *
     * - ONNX model name under model-free simeon backend
     *   → canonicalizes to "simeon-default" + warning
     * - simeon sentinel under onnxruntime backend
     *   → skipped, falls through to data-dir scan
     * - Missing model.onnx under resolvedDataDir when backend=onnxruntime
     *   → loose warning (not a hard error)
     *
     * @param config Daemon configuration
     * @param resolvedDataDir Data directory for ONNX model auto-detection
     * @return Validated ResolvedEmbeddingConfig
     */
    static ResolvedEmbeddingConfig
    resolveEmbeddingConfig(const DaemonConfig& config,
                           const std::filesystem::path& resolvedDataDir);

    /// Compatibility lookup retained for installed consumers; typed startup policy is preferred.
    static std::string resolveRerankerModel(const DaemonConfig& config);

    /// Compatibility lookup retained for installed consumers; typed plugin policy is preferred.

    /**
     * @brief Detect if embedding preload on startup is configured.
     *
     * Checks config file (embeddings.preload_on_startup) and
     * environment override (YAMS_EMBED_PRELOAD_ON_STARTUP).
     *
     * @param config Daemon configuration
     * @return true if preload is enabled
     */
    static bool detectEmbeddingPreloadFlag(const DaemonConfig& config);

    /**
     * @brief Resolve embedding chunk-selection policy from config with env overrides.
     *
     * Config keys:
     * - embeddings.selection.strategy = ranked|intro_headings
     * - embeddings.selection.mode = full|budgeted|adaptive
     * - embeddings.selection.max_chunks_per_doc = int
     * - embeddings.selection.max_chars_per_doc = int
     * - embeddings.selection.heading_boost = float
     * - embeddings.selection.intro_boost = float
     *
     * Environment overrides:
     * - YAMS_EMBED_SELECTION_STRATEGY
     * - YAMS_EMBED_SELECTION_MODE
     * - YAMS_EMBED_MAX_CHUNKS_PER_DOC
     * - YAMS_EMBED_MAX_CHARS_PER_DOC
     * - YAMS_EMBED_SELECTION_HEADING_BOOST
     * - YAMS_EMBED_SELECTION_INTRO_BOOST
     */
    static EmbeddingSelectionPolicy resolveEmbeddingSelectionPolicy();

    /**
     * @brief Resolve embedding chunking policy from config with env overrides.
     *
     * Config keys:
     * - embeddings.chunking.strategy = fixed|sentence|paragraph|recursive|sliding_window|markdown
     * - embeddings.chunking.use_tokens = 0|1
     * - embeddings.chunking.target = int
     * - embeddings.chunking.max = int
     * - embeddings.chunking.min = int
     * - embeddings.chunking.overlap = int
     * - embeddings.chunking.overlap_pct = float (0..1)
     * - embeddings.chunking.preserve_sentences = 0|1
     *
     * Environment overrides (backwards-compatible):
     * - YAMS_EMBED_CHUNK_STRATEGY
     * - YAMS_EMBED_CHUNK_USE_TOKENS
     * - YAMS_EMBED_CHUNK_TARGET
     * - YAMS_EMBED_CHUNK_MAX
     * - YAMS_EMBED_CHUNK_MIN
     * - YAMS_EMBED_CHUNK_OVERLAP
     * - YAMS_EMBED_CHUNK_OVERLAP_PCT
     * - YAMS_EMBED_CHUNK_PRESERVE_SENTENCES
     */
    static EmbeddingChunkingPolicy resolveEmbeddingChunkingPolicy();

    /**
     * @brief Resolve cached embedding dispatch policy for hot ingest dispatch paths.
     *
     * Combines selection and chunking policy resolution behind a short-lived cache so
     * per-document dispatch batches do not repeatedly parse config. TuneAdvisor caps
     * and stage masks remain live reads at call sites.
     */
    static EmbeddingDispatchPolicy resolveEmbeddingDispatchPolicy();

    /**
     * @brief Resolve topology-aware routing policy from config file.
     *
     * Reads [search.topology] keys. Callers apply these as defaults, then
     * overlay env vars (YAMS_SEARCH_TOPOLOGY_*) which take final precedence.
     * All fields are optional; unset keys are left nullopt.
     *
     * Config keys:
     * - search.topology.mode = disabled|weak_query_only|hybrid_assist
     * - search.topology.enable_weak_query_routing = true|false
     * - search.topology.vector_policy = augment|narrow|shadow|route_only
     * - search.evaluation.allow_uncertified_routes = true|false (route_only evaluation gate)
     * - search.topology.min_clusters = int
     * - search.topology.max_clusters = int
     * - search.topology.max_seed_documents = int
     * - search.topology.representative_limit = int
     * - search.topology.ann_candidate_limit = int
     * - search.topology.bq_candidate_limit = int
     * - search.topology.bq_prefix_dim = int
     * - search.topology.bq_rotation = none|fwht
     * - search.topology.adaptive_probe_score_gap = float
     * - search.topology.narrow_min_boundary_margin = float
     * - search.topology.max_docs = int
     * - search.topology.road_hops = int (0 = off; route_only and augment only)
     * - search.topology.road_beam_width = int (clusters kept per hop; read when road_hops > 0)
     * - search.topology.road_walk_window = int (0 = off; positions walked on each side of a
     *   routed hit along the cluster walk order; route_only and augment only)
     * - search.topology.expansion_output_limit = int (0 inherits global vector output)
     * - search.topology.medoid_boost = float
     * - search.topology.evidence_weight = float in [0,1]
     * - search.topology.route_scoring = current|size_weighted|seed_coverage
     * - search.topology.sparse_dense_alpha = float in [0,1]
     * - search.topology.min_route_score = float
     * - search.topology.route_calibration_fingerprint = string
     * - search.topology.route_calibration_policy_fingerprint = string
     * - search.topology.route_calibration_dataset_identity = string
     * - search.topology.route_calibration_queries = int
     * - search.topology.route_calibration_protected_candidates = int
     * - search.topology.route_calibration_missed_protected_candidates = int
     * - search.topology.route_min_calibration_queries = int
     * - search.topology.route_max_misses_per_thousand = int
     * - search.topology.route_calibration_min_boundary_margin = float
     * - search.topology.route_calibration_min_seed_hits = int
     * - search.topology.route_work_max_rows_visited = int
     * - search.topology.route_work_max_exact_distance_evaluations = int
     * - search.topology.route_work_max_ann_candidates = int
     * - search.topology.expansion_source = clusters|graph_neighbors
     * - search.topology.graph_neighbor_min_score = float
     * - search.topology.graph_neighbor_reciprocal_only = true|false
     * - search.topology.graph_weighted_seed_ranking = true|false
     * - search.topology.graph_vector_seed_probe = int
     * - search.topology.rrf_k = float
     */
    static TopologyRoutingPolicy resolveTopologyRoutingPolicy();
    /// Reads `search.query_log.enabled` and `search.query_log.max_entries`.
    static QueryLogPolicy resolveQueryLogPolicy();

    /**
     * @brief Resolve topology cluster-engine selection from config file.
     *
     * Reads [topology] keys. Callers apply `engine` to
     * TuningConfig::topologyAlgorithm (which seeds topology::makeEngine
     * dispatch).
     *
     * Config keys:
     * - topology.engine = connected|louvain|kmeans
     * - topology.routing_representatives = int
     * - topology.representative_rule = degree|medoid
     * - topology.boundary_spill = bool
     * - topology.boundary_spill_limit = int
     * - topology.boundary_spill_distance_ratio = float
     * - topology.boundary_spill_residual_penalty = float
     * - topology.features.entity_fusion = bool
     * - topology.features.entity_signature_k = int
     * - topology.features.entity_fusion_alpha = float
     * - topology.features.entity_min_confidence = float
     * - topology.features.matryoshka_coarse_view = bool
     * - topology.features.matryoshka_target_dim = int
     * - topology.features.minhash_sketch = bool
     * - topology.features.minhash_sketch_dim = int
     * - topology.features.minhash_alpha = float
     */
    static TopologyEnginePolicy resolveTopologyEnginePolicy();

    /**
     * @brief Resolve topology corpus-adaptive tuner config (Phase G).
     *
     * Disabled by default. Recognized TOML keys:
     * - topology.tuner.enabled                     = bool
     * - topology.tuner.cooldown_minutes            = int
     * - topology.tuner.doc_count_delta             = int
     * - topology.tuner.reward.alpha_singleton      = float
     * - topology.tuner.reward.beta_giant_cluster   = float
     * - topology.tuner.reward.gamma_gini_deviation = float
     * - topology.tuner.reward.delta_intra_edge     = float
     */
    static TopologyTunerPolicy resolveTopologyTunerPolicy();

    /**
     * @brief Resolve Simeon encoder config from env + config file.
     *
     * Precedence: env var > TOML > default. Env vars map to legacy
     * YAMS_SIMEON_* names kept for test-only overrides. Canonical keys:
     * - embeddings.simeon.encoder_profile = "configurable" | "fixed_hash_384"
     * - embeddings.simeon.ngram_mode     = "char" | "word" | "char_and_word"
     * - embeddings.simeon.ngram_min      = int
     * - embeddings.simeon.ngram_max      = int
     * - embeddings.simeon.sketch_dim     = int (power of two for fwht)
     * - embeddings.simeon.output_dim     = int
     * - embeddings.simeon.projection     = "achlioptas_sparse" | "dense_gaussian"
     *                                    | "very_sparse" | "sparse_jl" | "fwht"
     * - embeddings.simeon.l2_normalize   = bool
     * - embeddings.simeon.pq_bytes       = int (0 = off; reserved for
     *                                          post-encode PQ in storage layer)
     */
    /**
     * @brief Resolve Simeon encoder config from env + config file.
     *
     * Reads [embeddings.simeon] section from config.toml, with env
     * overrides YAMS_SIMEON_NGRAM_MODE, YAMS_SIMEON_NGRAM_MIN, etc.
     */
    static SimeonEncoderPolicy resolveSimeonEncoderPolicy();

    /// Resolve embedding-pipeline runtime settings (backend, model, batch, repair lock).
    static EmbeddingRuntimePolicy resolveEmbeddingRuntimePolicy();

    /**
     * @brief Resolve Simeon BM25 reranker config from env + config file.
     *
     * Precedence: env var > TOML > default. Canonical keys:
     * - embeddings.simeon.bm25.enabled         = bool (default true when
     *                                                 backend=simeon)
     * - embeddings.simeon.bm25.variant         = "atire" | "sab_smooth"
     * - embeddings.simeon.bm25.subword_gamma   = float
     * - embeddings.simeon.bm25.max_corpus_docs = int
     */
    static SimeonBm25Policy resolveSimeonBm25Policy();

    /**
     * @brief Resolve reranker backend selection from config.
     *
     * Canonical key:
     * - search.reranker_backend = "auto" | "simeon" | "colbert" | "none"
     *   ("onnx" is accepted for old configs; see chooseReranker in reranker_selection.h)
     *
     * When unset, callers default to "auto".
     */
    static RerankerBackendPolicy resolveRerankerBackendPolicy(const DaemonConfig& config);

    /**
     * @brief Resolve runtime instrumentation profile from [daemon.instrumentation].
     *
     * profile = "auto" (default) activates the memory profile when macOS
     * MallocStackLogging is active. profile = "memory" forces it; "normal"/"off"
     * disables it. Per-action suppression keys override profile defaults.
     */
    static InstrumentationPolicy resolveInstrumentationPolicy(const DaemonConfig& config);

    /**
     * @brief Compatibility resolver for [tuning.post_ingest] concurrency caps.
     *
     * New startup code applies the typed tuning snapshot through ConfigSections.
     */
    static PostIngestCaps resolvePostIngestCaps();

    /**
     * @brief Resolve WriteCoordinator tuning from config file (TOML keys):
     * - tuning.write_coordinator.kg_dedup_enabled   = bool (default true)
     * - tuning.write_coordinator.kg_dedup_max_edges = int (1000..1000000)
     */
    static WriteCoordinatorTuning resolveWriteCoordinatorTuning();

    /**
     * @brief Read an integer timeout from environment with bounds.
     *
     * @param envName Environment variable name
     * @param defaultMs Default value in milliseconds
     * @param minMs Minimum allowed value
     * @return Timeout in milliseconds
     */
    static int readTimeoutMs(const char* envName, int defaultMs, int minMs);
};

} // namespace yams::daemon
