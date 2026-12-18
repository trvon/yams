#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/SearchEngineManager.h>
#include <yams/daemon/components/thread_pool_naming.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/metadata/knowledge_graph_store.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/search/search_engine.h>
#include <yams/search/search_engine_builder.h>
#include <yams/search/search_engine_config.h>
#include <yams/search/simeon_lexical_backend.h>
#include <yams/search/topology_routing_session.h>
#include <yams/vector/embedding_generator.h>
#include <yams/vector/vector_database.h>

#include <spdlog/spdlog.h>
#include <boost/asio/as_tuple.hpp>
#include <boost/asio/associated_executor.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <algorithm>
#include <cctype>
#include <thread>

namespace yams::daemon {

namespace {
std::uint64_t nextLexicalDeltaEpoch(std::atomic<std::uint64_t>& counter) {
    return counter.fetch_add(1, std::memory_order_acq_rel) + 1;
}

constexpr std::size_t kMaxRecentLexicalDeltaDocs = 256;

std::string normalizeTopologyToken(std::string raw) {
    raw.erase(std::remove_if(raw.begin(), raw.end(),
                             [](unsigned char c) { return std::isspace(c) != 0; }),
              raw.end());
    std::transform(raw.begin(), raw.end(), raw.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    std::replace(raw.begin(), raw.end(), '-', '_');
    return raw;
}

std::optional<yams::search::SearchEngineConfig::TopologyRoutingMode>
parseTopologyRoutingMode(std::string raw) {
    raw = normalizeTopologyToken(std::move(raw));
    using Mode = yams::search::SearchEngineConfig::TopologyRoutingMode;
    if (raw == "disabled" || raw == "off" || raw == "none") {
        return Mode::Disabled;
    }
    if (raw == "weak_query_only" || raw == "weak" || raw == "weak_only") {
        return Mode::WeakQueryOnly;
    }
    if (raw == "hybrid_assist" || raw == "hybrid" || raw == "assist") {
        return Mode::HybridAssist;
    }
    return std::nullopt;
}

std::optional<yams::search::SearchEngineConfig::TopologyRouteScoringMode>
parseTopologyRouteScoringMode(std::string raw) {
    raw = normalizeTopologyToken(std::move(raw));
    using Mode = yams::search::SearchEngineConfig::TopologyRouteScoringMode;
    if (raw == "current" || raw == "default") {
        return Mode::Current;
    }
    if (raw == "size_weighted" || raw == "size") {
        return Mode::SizeWeighted;
    }
    if (raw == "seed_coverage" || raw == "seed" || raw == "coverage") {
        return Mode::SeedCoverage;
    }
    return std::nullopt;
}

std::optional<yams::search::SearchEngineConfig::TopologyVectorPolicy>
parseTopologyVectorPolicy(std::string raw) {
    raw = normalizeTopologyToken(std::move(raw));
    using Policy = yams::search::SearchEngineConfig::TopologyVectorPolicy;
    if (raw == "augment" || raw == "expand" || raw == "rescue") {
        return Policy::Augment;
    }
    if (raw == "narrow" || raw == "filter" || raw == "replace") {
        return Policy::Narrow;
    }
    if (raw == "shadow" || raw == "observe" || raw == "calibrate") {
        return Policy::Shadow;
    }
    if (raw == "route_only" || raw == "routed_only" || raw == "routeonly") {
        return Policy::RouteOnly;
    }
    return std::nullopt;
}
std::optional<yams::search::SearchEngineConfig::TopologyBqRotation>
parseTopologyBqRotation(std::string raw) {
    raw = normalizeTopologyToken(std::move(raw));
    using Rotation = yams::search::SearchEngineConfig::TopologyBqRotation;
    if (raw == "none") {
        return Rotation::None;
    }
    if (raw == "fwht") {
        return Rotation::Fwht;
    }
    return std::nullopt;
}
} // namespace

struct SearchEngineManager::RuntimePolicy {
    ConfigResolver::TopologyRoutingPolicy topologyRouting;
};

SearchEngineManager::SearchEngineManager()
    : compatibilityEnvironment_(yams::search::snapshotLegacySearchEnvironment()),
      runtimePolicy_(std::make_unique<RuntimePolicy>(
          RuntimePolicy{ConfigResolver::resolveTopologyRoutingPolicy()})),
      runtimeExecutor_(TuneAdvisor::searchRuntimeThreads()) {
    nameThreadPoolWorkers(runtimeExecutor_, TuneAdvisor::searchRuntimeThreads(), "yams-search-");
}

SearchEngineManager::~SearchEngineManager() {
    stopRuntime();
}

boost::asio::any_io_executor SearchEngineManager::getRuntimeExecutor() {
    return runtimeExecutor_.get_executor();
}

void SearchEngineManager::stopRuntime() {
    if (runtimeStopped_.exchange(true, std::memory_order_acq_rel)) {
        return;
    }
    runtimeExecutor_.stop();
    runtimeExecutor_.join();
}

std::shared_ptr<yams::search::SearchEngine> SearchEngineManager::getCachedEngine() const {
    std::shared_lock lock(snapshotMutex_);
    return cachedEngine_;
}

SearchEngineSnapshot SearchEngineManager::getSnapshot() const {
    return fsm_.snapshot();
}

std::optional<std::size_t> SearchEngineManager::topologyMaxClustersSnapshot() const {
    return runtimePolicy_ ? runtimePolicy_->topologyRouting.maxClusters : std::nullopt;
}

void SearchEngineManager::noteLexicalDeltaQueued(std::size_t documentCount) {
    if (documentCount == 0) {
        return;
    }
    lexicalDeltaPendingDocs_.fetch_add(static_cast<std::uint64_t>(documentCount),
                                       std::memory_order_relaxed);
    nextLexicalDeltaEpoch(lexicalDeltaQueuedEpoch_);
}

void SearchEngineManager::noteLexicalDeltaPublished(std::size_t documentCount) {
    if (documentCount == 0) {
        return;
    }

    const auto published = static_cast<std::uint64_t>(documentCount);
    lexicalDeltaPublishedDocs_.fetch_add(published, std::memory_order_relaxed);

    auto pending = lexicalDeltaPendingDocs_.load(std::memory_order_relaxed);
    while (true) {
        const auto nextPending = pending > published ? pending - published : 0;
        if (lexicalDeltaPendingDocs_.compare_exchange_weak(
                pending, nextPending, std::memory_order_acq_rel, std::memory_order_relaxed)) {
            break;
        }
    }
    nextLexicalDeltaEpoch(lexicalDeltaPublishedEpoch_);

    std::lock_guard<std::mutex> lock(lexicalDeltaMutex_);
    for (const auto& hash : pendingLexicalDeltaHashes_) {
        if (hash.empty() || recentLexicalDeltaSet_.contains(hash)) {
            continue;
        }
        recentLexicalDeltaOrder_.push_back(hash);
        recentLexicalDeltaSet_.insert(hash);
        while (recentLexicalDeltaOrder_.size() > kMaxRecentLexicalDeltaDocs) {
            auto evicted = std::move(recentLexicalDeltaOrder_.front());
            recentLexicalDeltaOrder_.pop_front();
            recentLexicalDeltaSet_.erase(evicted);
        }
    }
    pendingLexicalDeltaHashes_.clear();
}

SearchEngineManager::LexicalDeltaSnapshot
SearchEngineManager::getLexicalDeltaSnapshot() const noexcept {
    return {
        lexicalDeltaQueuedEpoch_.load(std::memory_order_relaxed),
        lexicalDeltaPublishedEpoch_.load(std::memory_order_relaxed),
        lexicalDeltaPendingDocs_.load(std::memory_order_relaxed),
        lexicalDeltaPublishedDocs_.load(std::memory_order_relaxed),
        static_cast<std::uint64_t>(recentLexicalDeltaSet_.size()),
    };
}

std::vector<std::string> SearchEngineManager::getRecentLexicalDeltaHashes() const {
    std::lock_guard<std::mutex> lock(lexicalDeltaMutex_);
    return std::vector<std::string>(recentLexicalDeltaOrder_.begin(),
                                    recentLexicalDeltaOrder_.end());
}

std::shared_ptr<yams::search::SearchEngine> SearchEngineManager::getEngine() const {
    std::shared_lock lock(engineMutex_);
    return engine_;
}

void SearchEngineManager::setEngine(const std::shared_ptr<yams::search::SearchEngine>& engine,
                                    bool vectorEnabled) {
    if (engine) {
        engine->setExecutor(runtimeExecutor_.get_executor());
    }
    {
        std::unique_lock lock(engineMutex_);
        engine_ = engine;
    }

    // Update FSM and snapshot
    if (engine) {
        SearchEngineRebuildCompletedEvent ev;
        ev.vectorEnabled = vectorEnabled;
        ev.durationMs = 0;
        fsm_.dispatch(ev);
    }
    refreshSnapshot();
}

void SearchEngineManager::clearEngine() {
    {
        std::unique_lock lock(engineMutex_);
        engine_.reset();
    }
    refreshSnapshot();
}

void SearchEngineManager::requestShutdown() {
    std::shared_ptr<yams::search::SearchEngine> eng;
    {
        std::shared_lock lock(engineMutex_);
        eng = engine_;
    }
    if (eng) {
        eng->requestShutdown();
    }
}

void SearchEngineManager::refreshSnapshot() {
    std::shared_ptr<yams::search::SearchEngine> eng;
    {
        std::shared_lock lock(engineMutex_);
        eng = engine_;
    }

    // Publish a shared_ptr snapshot so concurrent diagnostics (metrics polling)
    // cannot observe a raw dangling engine during rebuild/replace.
    std::unique_lock snapLock(snapshotMutex_);
    cachedEngine_ = std::move(eng);
}

boost::asio::awaitable<Result<std::shared_ptr<yams::search::SearchEngine>>>
SearchEngineManager::buildEngine(std::shared_ptr<yams::metadata::MetadataRepository> metadataRepo,
                                 std::shared_ptr<yams::metadata::KnowledgeGraphStore> kgStore,
                                 std::shared_ptr<yams::vector::VectorDatabase> vectorDatabase,
                                 std::shared_ptr<yams::vector::EmbeddingGenerator> embeddingGen,
                                 const std::string& reason,
                                 const boost::asio::any_io_executor& workerExecutor,
                                 bool enableSimeonLexicalBuild) {
    auto ex = co_await boost::asio::this_coro::executor;

    // Enable vector search only when vector database is provided
    bool vectorEnabled = (vectorDatabase != nullptr);

    if (vectorEnabled) {
        spdlog::info("[SearchEngineManager] Vector search enabled: vectorDatabase provided");
    } else {
        spdlog::info(
            "[SearchEngineManager] Vector search disabled: building text-only engine (will "
            "rebuild when vectors become available)");
    }

    // Dispatch FSM event: build started
    try {
        SearchEngineRebuildStartedEvent ev;
        ev.reason = reason;
        ev.includeVectorSearch = vectorEnabled;
        fsm_.dispatch(ev);
    } catch (...) { // NOLINT(bugprone-empty-catch): FSM failures must not interrupt build
    }

    spdlog::info("[SearchEngineManager] Build started: reason={} vector={} hang_guard=300s", reason,
                 vectorEnabled);

    // Create builder and configure
    auto builder = std::make_shared<yams::search::SearchEngineBuilder>();
    builder->withMetadataRepo(std::move(metadataRepo));
    if (kgStore)
        builder->withKGStore(std::move(kgStore));
    if (vectorEnabled && vectorDatabase)
        builder->withVectorDatabase(std::move(vectorDatabase));
    if (vectorEnabled && embeddingGen)
        builder->withEmbeddingGenerator(std::move(embeddingGen));

    auto opts = yams::search::SearchEngineBuilder::BuildOptions::makeDefault();
    opts.compatibilityEnvironment = compatibilityEnvironment_;
    opts.compatibilityEnvironmentSnapshotted = true;
    if (!tunerStatePath_.empty()) {
        opts.tunerStatePath = tunerStatePath_;
    }
    // Default daemon policy: vector is a peer retriever (always runs when the embedding
    // leg is available). Keep weak-query vector fanout disabled here so hybrid search
    // stays precision-biased instead of broadening semantic candidates whenever lexical
    // evidence is sparse.
    opts.config.enableWeakQueryFanoutBoost = false;
    {
        const auto backend = embeddingBackend_.empty() ? ConfigResolver::resolveEmbeddingBackend()
                                                       : embeddingBackend_;
        const auto bm25Policy = ConfigResolver::resolveSimeonBm25Policy();
        if (!enableSimeonLexicalBuild) {
            spdlog::warn("[simeon-lexical] async BM25 build suppressed by memory "
                         "instrumentation profile");
        } else if (backend == "simeon" && bm25Policy.enabled.value_or(true)) {
            yams::search::SimeonLexicalBackend::Config lexicalCfg;
            // Default the corpus byte cap from ResourceGovernor so it scales
            // with memoryBudgetBytes / pressure level. Explicit config still
            // wins below.
            if (auto governorCap = ResourceGovernor::instance().recommendLexicalCorpusBytes();
                governorCap > 0) {
                lexicalCfg.max_corpus_bytes = static_cast<std::size_t>(governorCap);
                constexpr std::size_t kAvgDocBytes = 4096;
                const std::size_t docsFromBudget = std::max<std::size_t>(
                    1024, static_cast<std::size_t>(governorCap) / kAvgDocBytes);
                lexicalCfg.max_corpus_docs = std::min(lexicalCfg.max_corpus_docs, docsFromBudget);
            }
            // The index built from that text has its own grant, re-read while
            // the build runs so a pressure rise stops it.
            lexicalCfg.max_index_bytes =
                static_cast<std::size_t>(ResourceGovernor::instance().recommendLexicalIndexBytes());
            lexicalCfg.index_budget_provider = [] {
                return static_cast<std::size_t>(
                    ResourceGovernor::instance().recommendLexicalIndexBytes());
            };
            if (bm25Policy.variant && *bm25Policy.variant == "atire") {
                lexicalCfg.variant = yams::search::SimeonLexicalBackend::Variant::Atire;
            }
            if (bm25Policy.subwordGamma) {
                lexicalCfg.subword_gamma = *bm25Policy.subwordGamma;
            }
            if (bm25Policy.maxCorpusDocs) {
                lexicalCfg.max_corpus_docs = *bm25Policy.maxCorpusDocs;
            }
            if (bm25Policy.maxCorpusBytes) {
                lexicalCfg.max_corpus_bytes = *bm25Policy.maxCorpusBytes;
            }
            if (bm25Policy.buildDocChunkBytes) {
                lexicalCfg.build_doc_chunk_bytes = *bm25Policy.buildDocChunkBytes;
            }
            if (bm25Policy.buildDocMaxChunks) {
                lexicalCfg.build_doc_max_chunks = *bm25Policy.buildDocMaxChunks;
            }
            if (bm25Policy.fragmentGeometryEnabled) {
                lexicalCfg.fragment_geometry_enabled = *bm25Policy.fragmentGeometryEnabled;
            }
            if (bm25Policy.fragmentGeometryEncoderProfile) {
                const auto& profile = *bm25Policy.fragmentGeometryEncoderProfile;
                if (profile == "fixed_hash_384") {
                    lexicalCfg.fragment_encoder_profile =
                        yams::search::SimeonLexicalBackend::FragmentEncoderProfile::FixedHash384;
                } else if (profile == "corpus_pmi") {
                    lexicalCfg.fragment_encoder_profile =
                        yams::search::SimeonLexicalBackend::FragmentEncoderProfile::CorpusPmi;
                } else {
                    spdlog::warn("[simeon-lexical] unknown fragment encoder profile '{}'; "
                                 "fragment geometry disabled",
                                 profile);
                    lexicalCfg.fragment_geometry_enabled = false;
                }
            }
            if (bm25Policy.fragmentGeometryMaxDocs) {
                lexicalCfg.fragment_geometry_max_docs = *bm25Policy.fragmentGeometryMaxDocs;
            }
            if (bm25Policy.fragmentGeometryMaxCorpusBytes) {
                lexicalCfg.fragment_geometry_max_corpus_bytes =
                    *bm25Policy.fragmentGeometryMaxCorpusBytes;
            }
            if (bm25Policy.fragmentGeometryPmiSampleDocs) {
                lexicalCfg.fragment_geometry_pmi_sample_docs =
                    *bm25Policy.fragmentGeometryPmiSampleDocs;
            }
            if (bm25Policy.fragmentGeometryPmiSampleBytes) {
                lexicalCfg.fragment_geometry_pmi_sample_bytes =
                    *bm25Policy.fragmentGeometryPmiSampleBytes;
            }
            // Router: default DISABLED. Simeon's own three-corpus BEIR
            // Evaluation shows SAB-smooth alone is
            // within ≤1.8 nDCG@10 points of the dual-build router while
            // using ~half the steady-state BM25 memory. Explicit
            // routerEnabled=true still opts in; the only preset understood
            // is "passE_scq0_clar3" (header's default RouterPreset) and
            // "off" remains a hard disable.
            const bool presetOff = bm25Policy.routerPreset && *bm25Policy.routerPreset == "off";
            lexicalCfg.router_enabled = bm25Policy.routerEnabled.value_or(false) && !presetOff;

            // Strategy router (EntropyRouter + Keyphrase/LeadField strategies).
            // Test env: YAMS_SIMEON_STRATEGY_ROUTER_ENABLED=1
            lexicalCfg.strategy_router_enabled = bm25Policy.strategyRouterEnabled.value_or(false);

            // Concept mining blends corpus bigram concepts into BM25 scores at query time.
            // Default enabled under normal memory pressure; automatically skipped when
            // ResourceGovernor pressure is Warning or higher unless explicitly configured.
            const auto pressure = ResourceGovernor::instance().getPressureLevel();
            const bool allowByPressure = pressure < ResourcePressureLevel::Warning;
            lexicalCfg.concept_mining_enabled =
                bm25Policy.conceptMiningEnabled.value_or(allowByPressure);
            const auto lexicalBudget = ResourceGovernor::instance().recommendLexicalIndexBytes();
            if (lexicalBudget <= 256ULL * 1024ULL * 1024ULL) {
                lexicalCfg.concept_max_concepts = 50'000;
            } else if (lexicalBudget <= 512ULL * 1024ULL * 1024ULL) {
                lexicalCfg.concept_max_concepts = 100'000;
            }

            opts.simeonLexicalConfig = lexicalCfg;
        }
    }

    // Topology routing selects query-ranked cluster members before the vector stage; the typed
    // vector policy decides whether to observe or apply route-restricted ANN.
    {
        const auto& tp = runtimePolicy_->topologyRouting;
        if (tp.mode) {
            if (auto mode = parseTopologyRoutingMode(*tp.mode); mode.has_value()) {
                opts.config.topologyRoutingMode = *mode;
            } else {
                spdlog::warn("Ignoring unknown search.topology.mode='{}'", *tp.mode);
            }
        }
        if (tp.vectorPolicy) {
            if (auto policy = parseTopologyVectorPolicy(*tp.vectorPolicy); policy.has_value()) {
                opts.config.topologyVectorPolicy = *policy;
            } else {
                spdlog::warn("Ignoring unknown search.topology.vector_policy='{}'",
                             *tp.vectorPolicy);
            }
        }
        if (tp.allowUncertifiedRouteOnly) {
            opts.config.allowUncertifiedRouteOnly = *tp.allowUncertifiedRouteOnly;
        }
        if (opts.config.topologyVectorPolicy ==
                yams::search::SearchEngineConfig::TopologyVectorPolicy::RouteOnly &&
            !opts.config.allowUncertifiedRouteOnly) {
            spdlog::warn("search.topology.vector_policy=route_only without "
                         "search.evaluation.allow_uncertified_routes=true runs as shadow");
        }
        if (tp.enableWeakQueryRouting && !tp.mode) {
            opts.config.topologyRoutingMode =
                yams::search::resolveTopologyRoutingMode(opts.config, tp.enableWeakQueryRouting);
        }
        if (tp.minClusters) {
            opts.config.topologyMinClusters = std::max<std::size_t>(1, *tp.minClusters);
        }
        if (tp.maxClusters) {
            opts.config.topologyMaxClusters = *tp.maxClusters;
        }
        if (tp.maxSeedDocuments) {
            opts.config.topologyMaxSeedDocuments = *tp.maxSeedDocuments;
        }
        if (tp.representativeLimit) {
            opts.config.topologyRoutingRepresentativeLimit = *tp.representativeLimit;
        }
        if (tp.annCandidateLimit) {
            opts.config.topologyRoutingAnnCandidateLimit = *tp.annCandidateLimit;
        }
        if (tp.bqCandidateLimit) {
            opts.config.topologyRoutingBqCandidateLimit = *tp.bqCandidateLimit;
        }
        if (tp.bqPrefixDimension) {
            opts.config.topologyRoutingBqPrefixDimension = *tp.bqPrefixDimension;
        }
        if (tp.bqRotation) {
            if (auto rotation = parseTopologyBqRotation(*tp.bqRotation); rotation.has_value()) {
                opts.config.topologyRoutingBqRotation = *rotation;
            } else {
                spdlog::warn("Ignoring unknown search.topology.bq_rotation='{}': expected none or "
                             "fwht",
                             *tp.bqRotation);
            }
        }
        if (tp.graphCommunitySource) {
            if (*tp.graphCommunitySource == "topology_snapshot" ||
                *tp.graphCommunitySource == "topology") {
                opts.config.graphCommunitySource =
                    search::SearchEngineConfig::GraphCommunitySource::TopologySnapshot;
            } else if (*tp.graphCommunitySource == "reciprocal_edges" ||
                       *tp.graphCommunitySource == "edges") {
                opts.config.graphCommunitySource =
                    search::SearchEngineConfig::GraphCommunitySource::ReciprocalEdges;
            } else {
                spdlog::warn("Unknown search.topology.graph_community_source '{}'; keeping '{}'",
                             *tp.graphCommunitySource, "reciprocal_edges");
            }
        }
        if (tp.adaptiveProbeScoreGap) {
            opts.config.topologyAdaptiveProbeScoreGap = std::max(0.0F, *tp.adaptiveProbeScoreGap);
        }
        if (tp.narrowMinBoundaryMargin) {
            opts.config.topologyNarrowMinBoundaryMargin =
                std::max(0.0F, *tp.narrowMinBoundaryMargin);
        }
        if (tp.maxDocs) {
            opts.config.topologyMaxDocs = *tp.maxDocs;
        }
        if (tp.roadHops) {
            opts.config.topologyRoadHops = *tp.roadHops;
        }
        if (tp.roadBeamWidth) {
            opts.config.topologyRoadBeamWidth = std::max<std::size_t>(1, *tp.roadBeamWidth);
        }
        if (tp.roadWalkWindow) {
            opts.config.topologyRoadWalkWindow = *tp.roadWalkWindow;
        }
        if (tp.expansionOutputLimit) {
            opts.config.topologyExpansionOutputLimit = *tp.expansionOutputLimit;
        }
        if (tp.medoidBoost) {
            opts.config.topologyMedoidBoost = std::max(0.0f, *tp.medoidBoost);
        }
        if (tp.evidenceWeight) {
            opts.config.topologyEvidenceWeight = std::clamp(*tp.evidenceWeight, 0.0f, 1.0f);
        }
        if (tp.routeScoring) {
            if (auto mode = parseTopologyRouteScoringMode(*tp.routeScoring); mode.has_value()) {
                opts.config.topologyRouteScoringMode = *mode;
            } else {
                spdlog::warn("Ignoring unknown search.topology.route_scoring='{}'",
                             *tp.routeScoring);
            }
        }
        if (tp.sparseDenseAlpha) {
            opts.config.topologySparseDenseAlpha = std::clamp(*tp.sparseDenseAlpha, 0.0f, 1.0f);
        }
        if (tp.minRouteScore) {
            opts.config.topologyMinRouteScore = std::max(0.0f, *tp.minRouteScore);
        }
        if (tp.routeCalibrationFingerprint) {
            opts.config.topologyRouteRiskCalibration.constructionFingerprint =
                *tp.routeCalibrationFingerprint;
        }
        if (tp.routeCalibrationPolicyFingerprint) {
            opts.config.topologyRouteRiskCalibration.routingPolicyFingerprint =
                *tp.routeCalibrationPolicyFingerprint;
        }
        if (tp.routeCalibrationDatasetIdentity) {
            opts.config.topologyRouteRiskCalibration.datasetIdentity =
                *tp.routeCalibrationDatasetIdentity;
        }
        if (tp.routeCalibrationQueries) {
            opts.config.topologyRouteRiskCalibration.calibrationQueries =
                *tp.routeCalibrationQueries;
        }
        if (tp.routeCalibrationProtectedCandidates) {
            opts.config.topologyRouteRiskCalibration.protectedCandidates =
                *tp.routeCalibrationProtectedCandidates;
        }
        if (tp.routeCalibrationMissedProtectedCandidates) {
            opts.config.topologyRouteRiskCalibration.missedProtectedCandidates =
                *tp.routeCalibrationMissedProtectedCandidates;
        }
        if (tp.routeMinCalibrationQueries) {
            opts.config.topologyRouteRiskCalibration.minCalibrationQueries =
                std::max<std::size_t>(1, *tp.routeMinCalibrationQueries);
        }
        if (tp.routeMaxMissesPerThousand) {
            opts.config.topologyRouteRiskCalibration.maxMissesPerThousand =
                std::min<std::size_t>(1000, *tp.routeMaxMissesPerThousand);
        }
        if (tp.routeCalibrationMinBoundaryMargin) {
            opts.config.topologyRouteRiskCalibration.minBoundaryMargin =
                std::max(0.0F, *tp.routeCalibrationMinBoundaryMargin);
        }
        if (tp.routeCalibrationMinSeedHits) {
            opts.config.topologyRouteRiskCalibration.minSeedHits = *tp.routeCalibrationMinSeedHits;
        }
        if (tp.routeWorkMaxRowsVisited) {
            opts.config.topologyRouteWorkBudget.maxRowsVisited = *tp.routeWorkMaxRowsVisited;
        }
        if (tp.routeWorkMaxExactDistanceEvaluations) {
            opts.config.topologyRouteWorkBudget.maxExactDistanceEvaluations =
                *tp.routeWorkMaxExactDistanceEvaluations;
        }
        if (tp.routeWorkMaxAnnCandidates) {
            opts.config.topologyRouteWorkBudget.maxAnnCandidates = *tp.routeWorkMaxAnnCandidates;
        }
        if (tp.expansionSource) {
            const auto s = *tp.expansionSource;
            if (s == "graph_neighbors" || s == "graph" || s == "neighbors" || s == "relations") {
                opts.config.topologyExpansionSource =
                    yams::search::SearchEngineConfig::TopologyExpansionSource::GraphNeighbors;
            } else if (s == "clusters" || s == "cluster") {
                opts.config.topologyExpansionSource =
                    yams::search::SearchEngineConfig::TopologyExpansionSource::Clusters;
            } else {
                spdlog::warn("Ignoring unknown search.topology.expansion_source='{}'", s);
            }
        }
        if (tp.graphNeighborMinScore) {
            opts.config.topologyGraphNeighborMinScore = std::max(0.0f, *tp.graphNeighborMinScore);
        }
        if (tp.graphNeighborReciprocalOnly) {
            opts.config.topologyGraphNeighborReciprocalOnly = *tp.graphNeighborReciprocalOnly;
        }
        if (tp.graphWeightedSeedRanking) {
            opts.config.topologyGraphWeightedSeedRanking = *tp.graphWeightedSeedRanking;
        }
        if (tp.graphVectorSeedProbe) {
            opts.config.topologyGraphVectorSeedProbe = *tp.graphVectorSeedProbe;
        }
        if (tp.rrfK) {
            opts.config.rrfK = std::clamp(*tp.rrfK, 1.0f, 10000.0f);
            spdlog::info("SearchEngine rrfK applied via config: {:.3f}", opts.config.rrfK);
        }
        if (tp.fusionStrategy) {
            std::string mode = *tp.fusionStrategy;
            std::transform(mode.begin(), mode.end(), mode.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
            if (mode == "convex_min_max" || mode == "convex") {
                opts.config.fusionStrategy =
                    yams::search::SearchEngineConfig::FusionStrategy::ConvexMinMax;
            } else {
                opts.config.fusionStrategy = yams::search::SearchEngineConfig::FusionStrategy::Rrf;
            }
            spdlog::info("SearchEngine fusionStrategy applied via config: {}",
                         yams::search::SearchEngineConfig::fusionStrategyToString(
                             opts.config.fusionStrategy));
        }
        if (tp.v2ProseLexicalWeight) {
            opts.config.v2.proseLexicalWeight = std::clamp(*tp.v2ProseLexicalWeight, 0.0f, 1.0f);
        }
        if (tp.v2CodeLexicalWeight) {
            opts.config.v2.codeLexicalWeight = std::clamp(*tp.v2CodeLexicalWeight, 0.0f, 1.0f);
        }
        if (tp.v2SimeonLexicalBlend) {
            opts.config.v2.simeonLexicalBlend = std::clamp(*tp.v2SimeonLexicalBlend, 0.0f, 1.0f);
        }
        if (tp.v2CandidateLimit) {
            opts.config.v2.candidateLimit = std::clamp<std::size_t>(*tp.v2CandidateLimit, 10, 2000);
        }
        if (tp.v2EnableSimeonLexical) {
            opts.config.v2.enableSimeonLexical = *tp.v2EnableSimeonLexical;
        }
        if (tp.v2EnableVector) {
            opts.config.v2.enableVector = *tp.v2EnableVector;
        }
        if (tp.v2AutoTuneFromCorpus) {
            opts.config.v2.autoTuneFromCorpus = *tp.v2AutoTuneFromCorpus;
        }
        if (tp.v2EnableQppAlpha) {
            opts.config.v2.enableQppAlpha = *tp.v2EnableQppAlpha;
        }
        if (tp.v2RerankTopK) {
            opts.config.v2.rerankTopK = std::clamp<std::size_t>(*tp.v2RerankTopK, 0, 500);
        }
        if (tp.v2RerankBlend) {
            opts.config.v2.rerankBlend = std::clamp(*tp.v2RerankBlend, 0.0f, 1.0f);
        }
        if (tp.enableDirectoryPrior) {
            opts.config.enableDirectoryPrior = *tp.enableDirectoryPrior;
        }
        if (tp.directoryPriorWeight) {
            opts.config.directoryPriorWeight = std::clamp(*tp.directoryPriorWeight, 0.0f, 1.0f);
        }
        if (tp.directoryPriorMinDirs) {
            opts.config.directoryPriorMinDirs =
                std::clamp<std::size_t>(*tp.directoryPriorMinDirs, 1, 10000);
        }
        if (tp.enableSelectiveFilterPushdown) {
            opts.config.enableSelectiveFilterPushdown = *tp.enableSelectiveFilterPushdown;
        }
        if (tp.rerankTopK) {
            opts.config.rerankTopK = *tp.rerankTopK;
            spdlog::info("SearchEngine rerankTopK applied via config: {}", opts.config.rerankTopK);
        }
        if (tp.rerankSnippetMaxChars) {
            opts.config.rerankSnippetMaxChars =
                std::clamp<std::size_t>(*tp.rerankSnippetMaxChars, 64, 4096);
            spdlog::info("SearchEngine rerankSnippetMaxChars applied via config: {}",
                         opts.config.rerankSnippetMaxChars);
        }
        if (tp.lexicalFloorTopN) {
            opts.config.lexicalFloorTopN = *tp.lexicalFloorTopN;
            opts.config.lexicalFloorTopNOverride = *tp.lexicalFloorTopN;
            spdlog::info("SearchEngine lexicalFloorTopN applied via config: {}",
                         opts.config.lexicalFloorTopN);
        }
        if (tp.vectorWeight) {
            const float clamped = std::clamp(*tp.vectorWeight, 0.0f, 10.0f);
            opts.config.vectorWeight = clamped;
            opts.config.vectorWeightOverride = clamped;
            spdlog::info("SearchEngine vectorWeight applied via config: {:.3f}",
                         opts.config.vectorWeight);
        }
        if (tp.lexicalRerankDepth) {
            opts.config.lexicalRerankDepth = *tp.lexicalRerankDepth;
            opts.config.lexicalRerankDepthOverride = *tp.lexicalRerankDepth;
            spdlog::info("SearchEngine lexicalRerankDepth applied via config: {}",
                         opts.config.lexicalRerankDepth);
        }
        if (tp.lexicalRerankWeight) {
            const float clamped = std::clamp(*tp.lexicalRerankWeight, 0.0f, 1.0f);
            opts.config.lexicalRerankWeight = clamped;
            opts.config.lexicalRerankWeightOverride = clamped;
            spdlog::info("SearchEngine lexicalRerankWeight applied via config: {:.3f}",
                         opts.config.lexicalRerankWeight);
        }
    }

    if (!vectorEnabled) {
        opts.config.vectorWeight = 0.0f;
        opts.config.vectorWeightOverride.reset();
        opts.config.vectorMaxResults = 0;
    }

    using RetT = Result<std::shared_ptr<yams::search::SearchEngine>>;

    // Event-driven build: post to worker, awaitable completes when work finishes.
    // A generous safety timer (300s) guards against true hangs only.

    co_return co_await boost::asio::async_initiate<decltype(boost::asio::use_awaitable),
                                                   void(std::exception_ptr, RetT)>(
        [this, builder, opts, workerExecutor, ex, vectorEnabled](auto handler) mutable {
            using HandlerT = std::decay_t<decltype(handler)>;
            auto handlerPtr = std::make_shared<HandlerT>(std::move(handler));
            auto completion_exec = boost::asio::get_associated_executor(*handlerPtr, ex);
            auto completed = std::make_shared<std::atomic<bool>>(false);

            auto timer = std::make_shared<boost::asio::steady_timer>(ex);
            timer->expires_after(std::chrono::seconds(300));
            timer->async_wait([=](const boost::system::error_code& ec) mutable {
                if (ec)
                    return;
                if (!completed->exchange(true, std::memory_order_acq_rel)) {
                    spdlog::error("[SearchEngineManager] Build hang guard triggered after 300s");
                    boost::asio::post(completion_exec, [h = std::move(*handlerPtr)]() mutable {
                        std::move(h)(std::exception_ptr{},
                                     RetT(Error{ErrorCode::InternalError, "build_hang_guard"}));
                    });
                }
            });

            boost::asio::post(workerExecutor, [=, this]() mutable {
                RetT result(Error{ErrorCode::InternalError, "unknown_error"});
                try {
                    auto r = builder->buildEmbedded(opts);
                    if (r) {
                        auto newEngine = r.value();
                        newEngine->setExecutor(runtimeExecutor_.get_executor());
                        {
                            std::unique_lock lock(engineMutex_);
                            if (engine_) {
                                newEngine->adoptTopologySnapshotCache(*engine_);
                            }
                            engine_ = newEngine;
                        }
                        refreshSnapshot();
                        try {
                            SearchEngineRebuildCompletedEvent ev;
                            ev.vectorEnabled = vectorEnabled;
                            ev.durationMs = 0;
                            fsm_.dispatch(ev);
                        } catch (const std::exception& e) {
                            spdlog::debug("SearchEngine rebuild-completed FSM dispatch failed: {}",
                                          e.what());
                        }

                        result = RetT(newEngine);
                        // Build the topology route index now, off the query path, so the first
                        // routed query does not. Posted separately: readiness does not wait.
                        boost::asio::post(workerExecutor, [newEngine]() {
                            try {
                                if (auto warmed = newEngine->prewarmTopologyRouting(); !warmed) {
                                    spdlog::debug("[SearchEngineManager] topology route warm-up "
                                                  "failed: {}",
                                                  warmed.error().message);
                                }
                            } catch (const std::exception& e) {
                                spdlog::debug("[SearchEngineManager] topology route warm-up "
                                              "threw: {}",
                                              e.what());
                            } catch (...) {
                                spdlog::debug("[SearchEngineManager] topology route warm-up "
                                              "threw (unknown)");
                            }
                        });
                    } else {
                        try {
                            SearchEngineRebuildFailedEvent ev;
                            ev.error = r.error().message;
                            fsm_.dispatch(ev);
                        } catch (const std::exception& e) {
                            spdlog::debug("SearchEngine rebuild-failed FSM dispatch failed: {}",
                                          e.what());
                        }
                        result = RetT(Error{ErrorCode::InternalError, r.error().message});
                    }
                } catch (const std::exception& e) {
                    result = RetT(Error{ErrorCode::InternalError, e.what()});
                } catch (...) {
                    result = RetT(Error{ErrorCode::InternalError, "Engine build exception"});
                }

                if (!completed->exchange(true, std::memory_order_acq_rel)) {
                    timer->cancel();
                    const bool ok = result.has_value();
                    spdlog::info("[SearchEngineManager] Build {}: vector={}",
                                 ok ? "completed" : "failed", vectorEnabled);
                    boost::asio::post(completion_exec, [h = std::move(*handlerPtr),
                                                        r = std::move(result)]() mutable {
                        std::move(h)(std::exception_ptr{}, std::move(r));
                    });
                } else {
                    spdlog::warn("[SearchEngineManager] Build finished after hang guard; "
                                 "engine installed for future use");
                }
            });
        },
        boost::asio::use_awaitable);
}

} // namespace yams::daemon
