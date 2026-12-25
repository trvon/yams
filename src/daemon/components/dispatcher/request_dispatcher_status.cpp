// Split from RequestDispatcher.cpp: status handler
#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <thread>
// pi-lens-ignore: fatal error
#include <yams/config/config_helpers.h>
#include <yams/daemon/components/DaemonLifecycleFsm.h>
#include <yams/daemon/components/DaemonMetrics.h>
#include <yams/daemon/components/dispatch_utils.hpp>
#include <yams/daemon/components/EmbeddingProviderFsm.h>
#include <yams/daemon/components/PluginHostFsm.h>
#include <yams/daemon/components/RequestDispatcher.h>
#include <yams/daemon/components/ServiceManagerFsm.h>
#include <yams/daemon/components/VectorIndexCoordinator.h>
#include <yams/daemon/components/WriteCoordinator.h>
#include <yams/daemon/daemon_lifecycle.h>
#include <yams/daemon/ipc/fsm_metrics_registry.h>
#include <yams/daemon/ipc/mux_metrics_registry.h>
#include <yams/daemon/ipc/stream_metrics_registry.h>
#include <yams/daemon/metric_keys.h>
#include <yams/daemon/p2p/p2p_manager.h>
#include <yams/metadata/kg_topology_analysis.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/storage/corpus_stats.h>
#include <yams/vector/vector_database.h>
#include <yams/version.hpp>

namespace yams::daemon {

namespace {

void setUint64Metric(StatusResponse& response, std::string_view lowKey, std::string_view highKey,
                     std::uint64_t value) {
    response.requestCounts[std::string(lowKey)] = static_cast<std::size_t>(value & 0xffffffffULL);
    response.requestCounts[std::string(highKey)] = static_cast<std::size_t>(value >> 32U);
}

uint32_t computeSnapshotRetryAfter(const DaemonMetrics::SnapshotFreshness& freshness,
                                   bool detailed) {
    const bool snapshotBusy = detailed ? freshness.detailStale : freshness.snapshotStale;
    if (!snapshotBusy) {
        return 0;
    }
    return std::max<uint32_t>(
        100u,
        detailed
            ? static_cast<uint32_t>(std::min<std::uint64_t>(freshness.detailAgeMs, 1000ULL))
            : static_cast<uint32_t>(std::min<std::uint64_t>(freshness.snapshotAgeMs, 1000ULL)));
}

void populateSemanticTopologyStats(GetStatsResponse& response, ServiceManager* serviceManager,
                                   bool requested) {
    if (!requested || serviceManager == nullptr) {
        return;
    }
    auto topology = metadata::analyzeDocumentTopology(serviceManager->getKgStore().get());
    if (!topology) {
        return;
    }
    response.additionalStats["kg_topology_document_nodes"] =
        std::to_string(topology->documentNodeCount);
    response.additionalStats["kg_topology_semantic_edges"] =
        std::to_string(topology->semanticEdgeCount);
    response.additionalStats["kg_topology_documents_with_neighbors"] =
        std::to_string(topology->documentsWithSemanticNeighbors);
    response.additionalStats["kg_topology_isolated_documents"] =
        std::to_string(topology->isolatedDocumentCount);
}

void populateStatusCoreFromSnapshot(StatusResponse& res, const MetricsSnapshot& snap,
                                    const DaemonMetrics::LiveCounterOverlay& live) {
    res.running = snap.running;
    res.version = snap.version;
    res.uptimeSeconds = snap.uptimeSeconds;
    res.requestsProcessed = live.populated ? live.requestsProcessed : snap.requestsProcessed;
    res.activeConnections = snap.activeConnections;
    res.maxConnections = snap.maxConnections;
    res.connectionSlotsFree = snap.connectionSlotsFree;
    res.oldestConnectionAge = snap.oldestConnectionAge;
    res.forcedCloseCount = snap.forcedCloseCount;
    res.proxyActiveConnections = snap.proxyActiveConnections;
    res.proxySocketPath = snap.proxySocketPath;
    res.memoryUsageMb = snap.memoryUsageMb;
    res.cpuUsagePercent = snap.cpuUsagePercent;
    res.ready = snap.ready;
    res.overallStatus = snap.overallStatus;
    res.lifecycleState = snap.lifecycleState;
    res.lastError = snap.lastError;
    res.fsmTransitions = snap.fsmTransitions;
    res.fsmHeaderReads = snap.fsmHeaderReads;
    res.fsmPayloadReads = snap.fsmPayloadReads;
    res.fsmPayloadWrites = snap.fsmPayloadWrites;
    res.fsmBytesSent = snap.fsmBytesSent;
    res.fsmBytesReceived = snap.fsmBytesReceived;
    res.muxActiveHandlers = snap.muxActiveHandlers;
    res.muxQueuedBytes = snap.muxQueuedBytes;
    res.muxWriterBudgetBytes = snap.muxWriterBudgetBytes;
    res.ipcPoolSize = snap.ipcPoolSize;
    res.ioPoolSize = snap.ioPoolSize;
    res.vectorDbInitAttempted = snap.vectorDbInitAttempted;
    res.vectorDbReady = snap.vectorDbReady;
    res.vectorDbDim = snap.vectorDbDim;
    res.databasePhase = snap.databasePhase;
    res.databasePhaseElapsedMs = snap.databasePhaseElapsedMs;
    res.maintenancePhase = snap.maintenancePhase;
    res.maintenancePhaseElapsedMs = snap.maintenancePhaseElapsedMs;
    res.databaseRecoveredAt = snap.databaseRecoveredAt;
    res.databaseRecoveredFrom = snap.databaseRecoveredFrom;
    res.storageWarning = snap.storageWarning;
    res.readinessStates[std::string(readiness::kVectorDbInitAttempted)] = res.vectorDbInitAttempted;
    res.readinessStates[std::string(readiness::kVectorDbReady)] = res.vectorDbReady;
    res.readinessStates[std::string(readiness::kVectorDbDim)] = (res.vectorDbDim > 0);
    res.embeddingAvailable = snap.embeddingAvailable;
    res.embeddingBackend = snap.embeddingBackend;
    res.embeddingModel = snap.embeddingModel;
    res.embeddingModelPath = snap.embeddingModelPath;
    res.embeddingDim = snap.embeddingDim;
    res.dataDir = snap.dataDir;
    res.logFile = snap.logFile;
    res.metadataDbPath = snap.metadataDbPath;
    res.vectorDbPath = snap.vectorDbPath;
    res.metadataWalBytes = snap.metadataWalBytes;
    res.vectorWalBytes = snap.vectorWalBytes;
    res.searchMetrics.active = live.populated ? live.searchActive : snap.searchActive;
    res.searchMetrics.queued = live.populated ? live.searchQueued : snap.searchQueued;
    res.searchMetrics.executed = live.populated ? live.searchExecuted : snap.searchExecuted;
    res.searchMetrics.cacheHitRate = snap.searchCacheHitRate;
    res.searchMetrics.avgLatencyUs = snap.searchAvgLatencyUs;
    res.searchMetrics.concurrencyLimit = snap.searchConcurrencyLimit;
    res.postIngestQueueDepth =
        static_cast<uint32_t>(live.populated ? live.postIngestQueued : snap.postIngestQueued);
    res.governorRssBytes = snap.governorRssBytes;
    res.governorBudgetBytes = snap.governorBudgetBytes;
    res.governorPressureLevel = snap.governorPressureLevel;
    res.governorHeadroomPct = snap.governorHeadroomPct;
    res.hostPressureSource = snap.hostPressureSource;
    res.hostPressureElevated = snap.hostPressureElevated;
    res.hostCpuPressurePct = snap.hostCpuPressurePct;
    res.hostIoPressurePct = snap.hostIoPressurePct;
    res.hostMemoryPressurePct = snap.hostMemoryPressurePct;
    res.hostLoadPerCpu = snap.hostLoadPerCpu;
    res.deferredBackgroundWork = snap.deferredBackgroundWork;
    res.onnxTotalSlots = snap.onnxTotalSlots;
    res.onnxUsedSlots = snap.onnxUsedSlots;
    res.onnxGlinerUsed = snap.onnxGlinerUsed;
    res.onnxEmbedUsed = snap.onnxEmbedUsed;
    res.onnxRerankerUsed = snap.onnxRerankerUsed;
}

void populateStatusCountsFromSnapshot(StatusResponse& res, const MetricsSnapshot& snap,
                                      const DaemonMetrics::SnapshotFreshness& freshness,
                                      const DaemonMetrics::LiveCounterOverlay& live,
                                      bool includeExtendedStatus,
                                      const ServiceManager* serviceManager,
                                      const StateComponent* state) {
    auto setVal = [&](std::string_view key, size_t val) { res.requestCounts.emplace(key, val); };
    auto setReady = [&](std::string_view key, bool val) { res.readinessStates.emplace(key, val); };
    const std::size_t postIngestQueued =
        live.populated ? live.postIngestQueued : snap.postIngestQueued;
    const std::size_t postIngestInflight =
        live.populated ? live.postIngestInflight : snap.postIngestInflight;
    const std::uint32_t searchActive = live.populated ? live.searchActive : snap.searchActive;
    const std::uint32_t searchQueued = live.populated ? live.searchQueued : snap.searchQueued;
    const std::uint64_t searchExecuted = live.populated ? live.searchExecuted : snap.searchExecuted;

    setReady(readiness::kVectorEmbeddingsAvailable, snap.vectorEmbeddingsAvailable);
    setReady(readiness::kVectorScoringEnabled, snap.vectorScoringEnabled);
    setVal(metrics::kVectorEmbeddingsAvailable, snap.vectorEmbeddingsAvailable ? 1 : 0);
    setVal(metrics::kVectorScoringEnabled, snap.vectorScoringEnabled ? 1 : 0);

    setReady(readiness::kSearchEngineBuildReasonInitial, snap.searchEngineBuildReason == "initial");
    setReady(readiness::kSearchEngineBuildReasonRebuild, snap.searchEngineBuildReason == "rebuild");
    setReady(readiness::kSearchEngineBuildReasonDegraded,
             snap.searchEngineBuildReason == "degraded");

    setVal(metrics::kWorkerThreads, snap.workerThreads);
    setVal(metrics::kWorkerActive, snap.workerActive);
    setVal(metrics::kWorkerQueued, snap.workerQueued);
    setVal(metrics::kPostIngestThreads, snap.postIngestThreads);
    setVal(metrics::kPostIngestQueued, postIngestQueued);
    setVal(metrics::kPostIngestRpcQueued, snap.postIngestRpcQueued);
    setVal(metrics::kSearchActive, searchActive);
    setVal(metrics::kSearchQueued, searchQueued);
    setVal(metrics::kSearchExecuted, static_cast<size_t>(searchExecuted));
    setVal(metrics::kSearchCacheHitRatePct, static_cast<size_t>(snap.searchCacheHitRate * 100.0));
    setVal(metrics::kSearchAvgLatencyUs, static_cast<size_t>(snap.searchAvgLatencyUs));
    setVal(metrics::kSearchConcurrencyLimit, snap.searchConcurrencyLimit);
    setVal(metrics::kSearchRejected, static_cast<size_t>(snap.searchRejected));
    setVal(metrics::kListActive, static_cast<size_t>(snap.listActive));
    setVal(metrics::kListRejected, static_cast<size_t>(snap.listRejected));
    setVal(metrics::kGrepActive, static_cast<size_t>(snap.grepActive));
    setVal(metrics::kGrepRejected, static_cast<size_t>(snap.grepRejected));
    setVal(metrics::kAddDeferred, static_cast<size_t>(snap.addDeferred));
    setVal(metrics::kAddRejected, static_cast<size_t>(snap.addRejected));
    setVal(metrics::kDeferredQueueDepth, snap.deferredQueueDepth);
    setVal(metrics::kPostIngestInflight, postIngestInflight);
    setVal(metrics::kPostIngestCapacity, snap.postIngestCapacity);
    setVal(metrics::kPostIngestDrained, (postIngestQueued == 0 && postIngestInflight == 0) ? 1 : 0);
    setVal(metrics::kPostIngestBackpressureRejects,
           static_cast<size_t>(snap.postIngestBackpressureRejects));

    if (snap.kgJobsCapacity > 0) {
        setVal(metrics::kKgQueueDepth, snap.kgJobsDepth);
        setVal(metrics::kKgJobsCapacity, snap.kgJobsCapacity);
        setVal(metrics::kKgJobsFillPct,
               static_cast<size_t>(std::clamp(snap.kgJobsFillRatio * 100.0, 0.0, 100.0)));
    }

    setVal(metrics::kPostIngestRpcCapacity, snap.postIngestRpcCapacity);
    setVal(metrics::kPostIngestRpcMaxPerBatch, snap.postIngestRpcMaxPerBatch);

    try {
        if (serviceManager) {
            try {
                auto ss = serviceManager->getServiceManagerFsmSnapshot();
                setVal(metrics::kServiceFsmState, static_cast<size_t>(ss.state));
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
            try {
                auto es = serviceManager->getEmbeddingProviderFsmSnapshot();
                const bool providerReady =
                    state && state->readiness.modelProviderReady.load(std::memory_order_relaxed);
                const bool embeddingOperational =
                    (es.state == EmbeddingProviderState::ModelReady) ||
                    (snap.embeddingAvailable || providerReady);
                setVal(metrics::kEmbeddingState, static_cast<size_t>(es.state));
                setReady(readiness::kEmbeddingReady, embeddingOperational);
                setReady(readiness::kEmbeddingDegraded,
                         es.state == EmbeddingProviderState::Degraded);
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
            try {
                auto ps = serviceManager->getPluginHostFsmSnapshot();
                const bool pluginsOperational =
                    (ps.state == PluginHostState::Ready) ||
                    (((ps.loadedCount > 0) ||
                      (state && state->readiness.pluginsReady.load(std::memory_order_relaxed))) &&
                     ps.state != PluginHostState::Failed);
                setVal(metrics::kPluginHostState, static_cast<size_t>(ps.state));
                setReady(readiness::kPluginsReady, pluginsOperational);
                setReady(readiness::kPluginsDegraded, ps.state == PluginHostState::Failed);
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
            try {
                const auto contentExtractorCount = serviceManager->getContentExtractors().size();
                const auto entityExtractorCount = serviceManager->entityExtractorCount();
                const bool titleExtractorReady = serviceManager->hasTitleExtractor();

                std::size_t skippedPlugins = 0;
                if (auto* abi = serviceManager->getAbiPluginHost()) {
                    skippedPlugins = abi->getLastScanSkips().size();
                }

                setVal(metrics::kContentExtractorsLoaded, contentExtractorCount);
                setVal(metrics::kEntityExtractorsLoaded, entityExtractorCount);
                setVal(metrics::kTitleExtractorEnabled, titleExtractorReady ? 1 : 0);
                setVal(metrics::kPluginSkippedCount, skippedPlugins);

                // Entity and title extractors are optional plugins: their counts above say
                // whether they are loaded, and a daemon without them is not waiting on them.
                setReady(readiness::kContentExtractorsReady, contentExtractorCount > 0);
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
        }
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }

    if (includeExtendedStatus) {
        try {
            if (serviceManager) {
                try {
                    setVal(metrics::kEmbedInflight, serviceManager->getEmbeddingInFlightJobs());
                    setVal(metrics::kEmbedQueued, serviceManager->getEmbeddingQueuedJobs());
                    setVal(metrics::kEmbedInferActive,
                           serviceManager->getEmbeddingActiveInferSubBatches());
                    setVal(metrics::kEmbedInferOldestMs,
                           serviceManager->getEmbeddingInferOldestMs());
                    setVal(metrics::kEmbedInferStarted,
                           serviceManager->getEmbeddingInferStartedCount());
                    setVal(metrics::kEmbedInferCompleted,
                           serviceManager->getEmbeddingInferCompletedCount());
                    setVal(metrics::kEmbedInferLastMs, serviceManager->getEmbeddingInferLastMs());
                    setVal(metrics::kEmbedInferMaxMs, serviceManager->getEmbeddingInferMaxMs());
                    setVal(metrics::kEmbedInferWarnCount,
                           serviceManager->getEmbeddingInferWarnCount());
                } catch (...) { // NOLINT(bugprone-empty-catch)
                }
                const auto& tc = serviceManager->getConfig().tuning;
                setVal(metrics::kTuningPostIngestCapacity, tc.postIngestCapacity);
                setVal(metrics::kTuningPostIngestThreadsMin, tc.postIngestThreadsMin);
                setVal(metrics::kTuningPostIngestThreadsMax, tc.postIngestThreadsMax);
                setVal(metrics::kTuningAdmitWarnThreshold, tc.admitWarnThreshold);
                setVal(metrics::kTuningAdmitStopThreshold, tc.admitStopThreshold);
            }
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
    }

    try {
        if (serviceManager) {
            setVal(metrics::kWorkCoordinatorActive, snap.workCoordinatorActiveWorkers);
            setVal(metrics::kWorkCoordinatorRunning, snap.workCoordinatorRunning ? 1 : 0);
            setVal(metrics::kWorkCoordinatorProgressProbesPosted,
                   snap.workCoordinatorProgressProbesPosted);
            setVal(metrics::kWorkCoordinatorProgressProbesCompleted,
                   snap.workCoordinatorProgressProbesCompleted);
            setVal(metrics::kWorkCoordinatorProgressProbeInFlight,
                   snap.workCoordinatorProgressProbeInFlight ? 1 : 0);
            setVal(metrics::kWorkCoordinatorLastProgressAgeMs,
                   snap.workCoordinatorLastProgressAgeMs);
            setVal(metrics::kVectorCheckpointPhase, snap.vectorCheckpointPhase);
            setVal(metrics::kVectorCheckpointRequests, snap.vectorCheckpointRequests);
            setVal(metrics::kVectorCheckpointCoalesced, snap.vectorCheckpointCoalesced);
            setVal(metrics::kVectorCheckpointStarted, snap.vectorCheckpointStarted);
            setVal(metrics::kVectorCheckpointCompleted, snap.vectorCheckpointCompleted);
            setVal(metrics::kVectorCheckpointTimedOut, snap.vectorCheckpointTimedOut);
            setVal(metrics::kVectorCheckpointPostFailures, snap.vectorCheckpointPostFailures);
            setVal(metrics::kVectorCheckpointQueuedAgeMs, snap.vectorCheckpointQueuedAgeMs);
            setVal(metrics::kVectorCheckpointRunningAgeMs, snap.vectorCheckpointRunningAgeMs);
        }
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }

    setVal(metrics::kRepairRunning, snap.repairRunning ? 1 : 0);
    setVal(metrics::kRepairInProgress, snap.repairInProgress ? 1 : 0);
    setVal(metrics::kRepairQueueDepth, snap.repairQueueDepth);
    setVal(metrics::kRepairFailedOperations, snap.repairFailedOperations);
    setVal(metrics::kRepairCurrentOperationCode, snap.repairCurrentOperationCode);
    setVal(metrics::kRepairCurrentOperationElapsedMs, snap.repairCurrentOperationElapsedMs);
    setVal(metrics::kTopologyRebuildRunning, snap.topologyRebuildRunning ? 1 : 0);
    setVal(metrics::kTopologyDirtyDocuments, static_cast<size_t>(snap.topologyDirtyDocuments));
    setVal(metrics::kTopologyLastDurationMs, static_cast<size_t>(snap.topologyLastDurationMs));
    setVal(metrics::kTopologyRebuildRunningAgeMs,
           static_cast<size_t>(snap.topologyRebuildRunningAgeMs));

    if (includeExtendedStatus) {
        const auto& lifetimeTotals = live.populated ? live.lifetimeTotals : snap.lifetimeTotals;
        if (lifetimeTotals) {
            const auto setTotal = [&](std::string_view key, LifetimeCounter counter) {
                setVal(key, static_cast<size_t>((*lifetimeTotals)[static_cast<size_t>(counter)]));
            };
            setTotal(metrics::kLifetimeRequests, LifetimeCounter::Requests);
            setTotal(metrics::kLifetimeSearches, LifetimeCounter::Searches);
            setTotal(metrics::kLifetimePostIngestProcessed, LifetimeCounter::PostIngestProcessed);
            setTotal(metrics::kLifetimePostIngestFailed, LifetimeCounter::PostIngestFailed);
            setTotal(metrics::kLifetimeRepairBatches, LifetimeCounter::RepairBatches);
            setTotal(metrics::kLifetimeRepairEmbeddings, LifetimeCounter::RepairEmbeddings);
            setTotal(metrics::kLifetimeDedupSavedBytes, LifetimeCounter::DedupSavedBytes);
        }
        setVal(metrics::kPostIngestProcessed,
               live.populated ? live.postIngestProcessed : snap.postIngestProcessed);
        setVal(metrics::kPostIngestFailed,
               live.populated ? live.postIngestFailed : snap.postIngestFailed);
        setVal(metrics::kPostIngestLatencyEma, static_cast<size_t>(snap.postIngestLatencyMsEma));
        setVal(metrics::kPostIngestRateEma, static_cast<size_t>(snap.postIngestRateSecEma));
        setVal(metrics::kExtractionInflight, snap.extractionInFlight);
        setVal(metrics::kKgQueued, snap.kgQueued);
        setVal(metrics::kKgDropped, snap.kgDropped);
        setVal(metrics::kKgConsumed, snap.kgConsumed);
        setVal(metrics::kKgInflight, snap.kgInFlight);
        setVal(metrics::kKgQueueDepth, snap.kgQueueDepth);
        setVal(metrics::kEntityQueued, snap.entityQueued);
        setVal(metrics::kEntityDropped, snap.entityDropped);
        setVal(metrics::kEntityConsumed, snap.entityConsumed);
        setVal(metrics::kEntityInflight, snap.entityInFlight);
        setVal(metrics::kEntityQueueDepth, snap.entityQueueDepth);
        setVal(metrics::kTitleQueueDepth, snap.titleQueueDepth);
        setVal(metrics::kTitleInflight, snap.titleInFlight);
        setVal(metrics::kPostTitleLimit, snap.titleConcurrencyLimit);
        setVal(metrics::kTitleQueued, snap.titleQueued);
        setVal(metrics::kTitleDropped, snap.titleDropped);
        setVal(metrics::kTitleConsumed, snap.titleConsumed);
        setVal(metrics::kFts5Queued, snap.fts5Queued);
        setVal(metrics::kFts5Dropped, snap.fts5Dropped);
        setVal(metrics::kFts5Consumed, snap.fts5Consumed);
        setVal(metrics::kStreamTotal, snap.streamTotal);
        setVal(metrics::kStreamBatches, snap.streamBatches);
        setVal(metrics::kStreamKeepalives, snap.streamKeepalives);
        setVal(metrics::kStreamTtfbAvgMs, snap.streamTtfbAvgMs);
        setVal(metrics::kRepairBatchesAttempted,
               live.populated ? live.repairBatchesAttempted : snap.repairBatchesAttempted);
        setVal(metrics::kRepairEmbeddingsGenerated,
               live.populated ? live.repairEmbeddingsGenerated : snap.repairEmbeddingsGenerated);
        setVal(metrics::kRepairEmbeddingsSkipped, snap.repairEmbeddingsSkipped);
        setVal(metrics::kRepairIdleTicks, snap.repairIdleTicks);
        setVal(metrics::kRepairBusyTicks, snap.repairBusyTicks);
        setVal(metrics::kRepairTotalBacklog, snap.repairTotalBacklog);
        setVal(metrics::kRepairProcessed, snap.repairProcessed);
        setVal(metrics::kRepairPathTreeRepaired, snap.repairPathTreeRepaired);
        setVal(metrics::kTopologyLastSuccessAgeMs,
               static_cast<size_t>(snap.topologyLastSuccessAgeMs));
        setVal(metrics::kTopologyRebuildLagMs, static_cast<size_t>(snap.topologyRebuildLagMs));
        setVal(metrics::kTopologyRebuildsTotal, static_cast<size_t>(snap.topologyRebuildsTotal));
        setVal(metrics::kTopologyRebuildFailuresTotal,
               static_cast<size_t>(snap.topologyRebuildFailuresTotal));
        setVal(metrics::kTopologyLastDocumentsRequested,
               static_cast<size_t>(snap.topologyLastDocumentsRequested));
        setVal(metrics::kTopologyLastDocumentsProcessed,
               static_cast<size_t>(snap.topologyLastDocumentsProcessed));
        setVal(metrics::kTopologyLastClustersBuilt,
               static_cast<size_t>(snap.topologyLastClustersBuilt));
        setVal(metrics::kTopologyLastMembershipsBuilt,
               static_cast<size_t>(snap.topologyLastMembershipsBuilt));
        setVal(metrics::kTopologyLastDirtySeedCount,
               static_cast<size_t>(snap.topologyLastDirtySeedCount));
        setVal(metrics::kTopologyLastDirtyRegionDocs,
               static_cast<size_t>(snap.topologyLastDirtyRegionDocs));
        setVal(metrics::kTopologyLastCoalescedDirtySets,
               static_cast<size_t>(snap.topologyLastCoalescedDirtySets));
        setVal(metrics::kTopologyLastFallbackFullRebuilds,
               static_cast<size_t>(snap.topologyLastFallbackFullRebuilds));
        setVal(metrics::kFilesAdded, static_cast<size_t>(snap.filesAdded));
        setVal(metrics::kDirectoriesAdded, static_cast<size_t>(snap.directoriesAdded));
        setVal(metrics::kFilesProcessed, static_cast<size_t>(snap.filesProcessed));
        setVal(metrics::kDirectoriesProcessed, static_cast<size_t>(snap.directoriesProcessed));
        setVal(metrics::kPostExtractionLimit, snap.postExtractionLimit);
        setVal(metrics::kPostKgLimit, snap.postKgLimit);
        setVal(metrics::kPostEntityLimit, snap.postEntityLimit);
        setVal(metrics::kPostEnrichLimit, snap.postEnrichLimit);
        setVal(metrics::kEnrichInflight, snap.enrichInflight);
        setVal(metrics::kEnrichQueueDepth, snap.enrichQueueDepth);
        try {
            setVal(metrics::kPostIngestUseBus,
                   yams::daemon::TuneAdvisor::useInternalBusForPostIngest() ? 1 : 0);
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
        setVal(metrics::kPostEmbedLimit, snap.postEmbedLimit);
        try {
            auto& bus = InternalEventBus::instance();
            setVal(metrics::kBusEmbedQueued, bus.embedQueued());
            setVal(metrics::kBusEmbedConsumed, bus.embedConsumed());
            setVal(metrics::kBusEmbedDropped, bus.embedDropped());
            setVal(metrics::kBusEmbedPreparedDocsQueued, bus.embedPreparedDocsQueued());
            setVal(metrics::kBusEmbedPreparedChunksQueued, bus.embedPreparedChunksQueued());
            setVal(metrics::kBusEmbedHashOnlyDocsQueued, bus.embedHashOnlyDocsQueued());
            setVal(metrics::kBusPostQueued, bus.postQueued());
            setVal(metrics::kBusPostConsumed, bus.postConsumed());
            setVal(metrics::kBusPostDropped, bus.postDropped());
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
        setVal(metrics::kWatchEnabled, snap.watchEnabled ? 1 : 0);
        if (snap.watchIntervalMs > 0) {
            setVal(metrics::kWatchIntervalMs, snap.watchIntervalMs);
        }
    }

    res.retryAfterMs = std::max(res.retryAfterMs, snap.retryAfterMs);
    setVal("status_snapshot_age_ms", static_cast<size_t>(freshness.snapshotAgeMs));
    setVal("status_snapshot_stale", freshness.snapshotStale ? 1U : 0U);
    setVal("status_detail_age_ms", static_cast<size_t>(freshness.detailAgeMs));
    setVal("status_detail_stale", freshness.detailStale ? 1U : 0U);
    setVal("status_detail_available", freshness.detailAvailable ? 1U : 0U);
    for (const auto& [k, v] : snap.readinessStates)
        res.readinessStates[k] = v;
    for (const auto& [k, v] : snap.initProgress)
        res.initProgress[k] = v;

    if (serviceManager) {
        const auto& policy = serviceManager->getConfig().searchMaintenance;
        res.searchAutomaticRebuildsEnabled = policy.automaticRebuildsEnabled.value_or(true);
        res.searchAutomaticRebuildsSource = policy.automaticRebuildsSource;
        res.runtimeTuning = serviceManager->getRuntimeTuningStatus();
    }

    if (includeExtendedStatus) {
        res.dataDir = snap.dataDir;
        res.contentStoreRoot = snap.contentStoreRoot;
        res.contentStoreError = snap.contentStoreError;
        res.searchTuningState = snap.searchTuningState;
        res.searchTuningReason = snap.searchTuningReason;
        res.searchTuningParams = snap.searchTuningParams;
    }

    setVal(metrics::kPressureLevel, static_cast<size_t>(snap.governorPressureLevel));

    if (includeExtendedStatus) {
        setVal(metrics::kStoragePressureLevel, snap.storagePressureLevel);
        setVal(metrics::kStorageWarningFreePercentBp, snap.storageWarningFreePercentBp);
        if (snap.storageCapacityBytes > 0) {
            setUint64Metric(res, metrics::kStorageCapacityBytesLow,
                            metrics::kStorageCapacityBytesHigh, snap.storageCapacityBytes);
            setUint64Metric(res, metrics::kStorageAvailableBytesLow,
                            metrics::kStorageAvailableBytesHigh, snap.storageAvailableBytes);
        }
        if (snap.storageWriteAdmissionBytes > 0) {
            setUint64Metric(res, metrics::kStorageWriteAdmissionBytesLow,
                            metrics::kStorageWriteAdmissionBytesHigh,
                            snap.storageWriteAdmissionBytes);
        }
        if (snap.storageEmergencyReserveBytes > 0) {
            setUint64Metric(res, metrics::kStorageEmergencyReserveBytesLow,
                            metrics::kStorageEmergencyReserveBytesHigh,
                            snap.storageEmergencyReserveBytes);
        }
        if (snap.logicalBytes > 0)
            setVal(metrics::kStorageLogicalBytes, static_cast<size_t>(snap.logicalBytes));
        if (snap.physicalBytes > 0)
            setVal(metrics::kStoragePhysicalBytes, static_cast<size_t>(snap.physicalBytes));
        if (snap.storeObjects > 0)
            setVal(metrics::kStorageDocuments, static_cast<size_t>(snap.storeObjects));
        if (snap.logicalBytes > 0 && snap.physicalBytes > 0) {
            std::uint64_t saved = (snap.logicalBytes > snap.physicalBytes)
                                      ? (snap.logicalBytes - snap.physicalBytes)
                                      : 0ULL;
            setVal(metrics::kStorageSavedBytes, static_cast<size_t>(saved));
            std::uint64_t pct = snap.logicalBytes ? (saved * 100ULL) / snap.logicalBytes : 0ULL;
            setVal(metrics::kStorageSavedPct, static_cast<size_t>(pct));
        }
        if (snap.casPhysicalBytes > 0)
            setVal(metrics::kCasPhysicalBytes, static_cast<size_t>(snap.casPhysicalBytes));
        if (snap.casUniqueRawBytes > 0)
            setVal(metrics::kCasUniqueRawBytes, static_cast<size_t>(snap.casUniqueRawBytes));
        const std::uint64_t casDedupSavedBytes =
            live.populated ? live.casDedupSavedBytes : snap.casDedupSavedBytes;
        if (casDedupSavedBytes > 0)
            setVal(metrics::kCasDedupSavedBytes, static_cast<size_t>(casDedupSavedBytes));
        if (snap.casCompressSavedBytes > 0)
            setVal(metrics::kCasCompressSavedBytes,
                   static_cast<size_t>(snap.casCompressSavedBytes));
        if (snap.metadataPhysicalBytes > 0)
            setVal(metrics::kMetadataPhysicalBytes,
                   static_cast<size_t>(snap.metadataPhysicalBytes));
        if (snap.indexPhysicalBytes > 0)
            setVal(metrics::kIndexPhysicalBytes, static_cast<size_t>(snap.indexPhysicalBytes));
        if (snap.vectorPhysicalBytes > 0)
            setVal(metrics::kVectorPhysicalBytes, static_cast<size_t>(snap.vectorPhysicalBytes));
        if (snap.logsTmpPhysicalBytes > 0)
            setVal(metrics::kLogsTmpPhysicalBytes, static_cast<size_t>(snap.logsTmpPhysicalBytes));
        if (snap.physicalTotalBytes > 0)
            setVal(metrics::kPhysicalTotalBytes, static_cast<size_t>(snap.physicalTotalBytes));
        if (snap.physicalScanPending)
            setVal(metrics::kPhysicalScanPending, 1);
    }

    setVal(metrics::kDbWritePoolWaitingRequests, snap.dbWritePoolWaitingRequests);
    setVal(metrics::kDbReadPoolWaitingRequests, snap.dbReadPoolWaitingRequests);
    if (includeExtendedStatus) {
        setVal(metrics::kDbWritePoolAvailable, snap.dbWritePoolAvailable ? 1 : 0);
        setVal(metrics::kDbWritePoolTotalConnections, snap.dbWritePoolTotalConnections);
        setVal(metrics::kDbWritePoolAvailableConnections, snap.dbWritePoolAvailableConnections);
        setVal(metrics::kDbWritePoolActiveConnections, snap.dbWritePoolActiveConnections);
        setVal(metrics::kDbWritePoolMaxObservedWaiting, snap.dbWritePoolMaxObservedWaiting);
        setVal(metrics::kDbWritePoolTotalWaitMicros,
               static_cast<size_t>(snap.dbWritePoolTotalWaitMicros));
        setVal(metrics::kDbWritePoolTimeoutCount, snap.dbWritePoolTimeoutCount);
        setVal(metrics::kDbWritePoolFailedAcquisitions, snap.dbWritePoolFailedAcquisitions);
        setVal(metrics::kDbWritePoolSlowHolders, snap.dbWritePoolSlowHolders);
        setVal(metrics::kDbWritePoolMaxHolderMicros,
               static_cast<size_t>(snap.dbWritePoolMaxHolderMicros));
        setVal(metrics::kDbReadPoolAvailable, snap.dbReadPoolAvailable ? 1 : 0);
        setVal(metrics::kDbReadPoolTotalConnections, snap.dbReadPoolTotalConnections);
        setVal(metrics::kDbReadPoolAvailableConnections, snap.dbReadPoolAvailableConnections);
        setVal(metrics::kDbReadPoolActiveConnections, snap.dbReadPoolActiveConnections);
        setVal(metrics::kDbReadPoolMaxObservedWaiting, snap.dbReadPoolMaxObservedWaiting);
        setVal(metrics::kDbReadPoolTotalWaitMicros,
               static_cast<size_t>(snap.dbReadPoolTotalWaitMicros));
        setVal(metrics::kDbReadPoolTimeoutCount, snap.dbReadPoolTimeoutCount);
        setVal(metrics::kDbReadPoolFailedAcquisitions, snap.dbReadPoolFailedAcquisitions);
        setVal(metrics::kDbReadPoolSlowHolders, snap.dbReadPoolSlowHolders);
        setVal(metrics::kDbReadPoolMaxHolderMicros,
               static_cast<size_t>(snap.dbReadPoolMaxHolderMicros));
    }

    const std::uint64_t docsTotal = live.populated ? live.documentsTotal : snap.documentsTotal;
    const std::uint64_t docsIndexed =
        live.populated ? live.documentsIndexed : snap.documentsIndexed;
    const std::uint64_t docsExtracted =
        live.populated ? live.documentsContentExtracted : snap.documentsContentExtracted;
    const std::uint64_t docsEmbedded =
        live.populated ? live.documentsEmbedded : snap.documentsEmbedded;
    setVal(metrics::kDocumentsTotal, static_cast<size_t>(docsTotal));
    if (includeExtendedStatus) {
        setVal(metrics::kDocumentsIndexed, static_cast<size_t>(docsIndexed));
        setVal(metrics::kDocumentsContentExtracted, static_cast<size_t>(docsExtracted));
        setVal(metrics::kDocumentsEmbedded, static_cast<size_t>(docsEmbedded));
        setVal(metrics::kVectorCount, static_cast<size_t>(snap.vectorRowsExact));
        setVal(metrics::kIndexVisible, (docsIndexed > 0) ? 1 : 0);
        if (serviceManager) {
            setVal(metrics::kSnapshotPersisted,
                   static_cast<size_t>(serviceManager->getSnapshotsPersistedCount()));
        }
        // WAL data-system optics (detailed only): counters from WalMetricsProvider.
        setVal(metrics::kWALActiveTransactions, static_cast<size_t>(snap.walActiveTransactions));
        setVal(metrics::kWALPendingEntries, static_cast<size_t>(snap.walPendingEntries));
        setVal(metrics::kWALTotalEntries, static_cast<size_t>(snap.walTotalEntries));
        setVal(metrics::kWALTotalBytes, static_cast<size_t>(snap.walTotalBytes));
        setVal(metrics::kWALLogFileCount, static_cast<size_t>(snap.walLogFileCount));
    }
}

void populateStatusFromSnapshot(StatusResponse& res, const DaemonMetrics::SnapshotView& view,
                                bool includeExtendedStatus, const ServiceManager* serviceManager,
                                const StateComponent* state) {
    const auto& snap = *view.base;
    res.retryAfterMs = computeSnapshotRetryAfter(view.freshness, includeExtendedStatus);
    populateStatusCoreFromSnapshot(res, snap, view.live);
    populateStatusCountsFromSnapshot(res, snap, view.freshness, view.live, includeExtendedStatus,
                                     serviceManager, state);
    for (const auto& [key, value] : snap.memoryBreakdownBytes) {
        res.requestCounts[std::string{"status_mem_"} + key] = static_cast<size_t>(value);
    }
    for (const auto& [key, value] : snap.diagnosticCounters) {
        res.requestCounts[std::string{"status_diag_"} + key] = static_cast<size_t>(value);
    }
    if (state) {
        res.requestCounts["add_phase_dispatch_samples"] =
            static_cast<size_t>(state->stats.addDispatchSamples.load(std::memory_order_relaxed));
        res.requestCounts["add_phase_dispatch_total_us"] =
            static_cast<size_t>(state->stats.addDispatchTotalUs.load(std::memory_order_relaxed));
        res.requestCounts["add_phase_dispatch_max_us"] =
            static_cast<size_t>(state->stats.addDispatchMaxUs.load(std::memory_order_relaxed));
        res.requestCounts["add_phase_fingerprint_total_us"] =
            static_cast<size_t>(state->stats.addFingerprintTotalUs.load(std::memory_order_relaxed));
        res.requestCounts["add_phase_fingerprint_max_us"] =
            static_cast<size_t>(state->stats.addFingerprintMaxUs.load(std::memory_order_relaxed));
        res.requestCounts["add_phase_enqueue_total_us"] =
            static_cast<size_t>(state->stats.addEnqueueTotalUs.load(std::memory_order_relaxed));
        res.requestCounts["add_phase_enqueue_max_us"] =
            static_cast<size_t>(state->stats.addEnqueueMaxUs.load(std::memory_order_relaxed));
    }
}

} // namespace

boost::asio::awaitable<Response> RequestDispatcher::handleStatusRequest(const StatusRequest& req) {
    // Minimal and safe status path using centralized DaemonMetrics when available
    const auto requestStart = std::chrono::steady_clock::now();
    StatusResponse res;
    res.supportsPathUnlink = true;
    const bool includeExtendedStatus = req.detailed;
    auto finalizeStatusResponse = [&]() -> Response {
        const auto totalUs = std::chrono::duration_cast<std::chrono::microseconds>(
                                 std::chrono::steady_clock::now() - requestStart)
                                 .count();
        res.requestCounts["phase_dispatch_total_us"] = static_cast<size_t>(totalUs);
        try {
            if (state_) {
                const auto currentCount =
                    state_->stats.requestsProcessed.fetch_add(1, std::memory_order_relaxed) + 1;
                res.requestsProcessed = currentCount;
            }
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
        return Response{res};
    };
    try {
        // Status path returns cached snapshot - NO I/O on request path
        // DaemonMetrics background thread keeps cache hot
        if (metrics_) {
            auto view = metrics_->getSnapshotView(req.detailed);
            if (!view || !view->base) {
                // Fallback: return minimal response if snapshot is null
                res.running = true;
                res.version = YAMS_VERSION_STRING;
                res.ready = false;
                res.overallStatus = "initializing";
                co_return finalizeStatusResponse();
            }
            populateStatusFromSnapshot(res, *view, includeExtendedStatus, serviceManager_, state_);
        }
        // Always overlay live database-phase + storage-warning fields from state_
        // so a stale snapshot (e.g. polling has not yet refreshed after a phase
        // transition) cannot mask the current value the operator asks about.
        if (state_) {
            try {
                std::lock_guard<std::mutex> lk(state_->readiness.recoveryMutex);
                res.databasePhase = state_->readiness.databasePhase;
                if (state_->readiness.databasePhaseSince.time_since_epoch().count() != 0) {
                    res.databasePhaseElapsedMs = static_cast<uint64_t>(
                        std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::steady_clock::now() - state_->readiness.databasePhaseSince)
                            .count());
                }
                res.maintenancePhase = state_->readiness.maintenancePhase;
                if (state_->readiness.maintenancePhaseSince.time_since_epoch().count() != 0) {
                    res.maintenancePhaseElapsedMs =
                        static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                                  std::chrono::steady_clock::now() -
                                                  state_->readiness.maintenancePhaseSince)
                                                  .count());
                }
                res.databaseRecoveredAt = state_->readiness.databaseRecoveredAt;
                res.databaseRecoveredFrom = state_->readiness.databaseRecoveredFrom;
                res.storageWarning = state_->readiness.storageWarning;
            } catch (...) { // NOLINT(bugprone-empty-catch)
                // Best effort; leave whatever the snapshot populated.
            }
        }
        if (!metrics_ && state_) {
            auto uptime = std::chrono::steady_clock::now() - state_->stats.startTime;
            res.running = true;
            res.version = YAMS_VERSION_STRING;
            res.uptimeSeconds = std::chrono::duration_cast<std::chrono::seconds>(uptime).count();
            res.requestsProcessed = state_->stats.requestsProcessed.load();
            res.activeConnections = state_->stats.activeConnections.load();
            try {
                auto lifecycleSnapshot =
                    lifecycle_ ? lifecycle_->getLifecycleSnapshot() : LifecycleSnapshot{};
                if (lifecycleSnapshot.state == LifecycleState::Ready ||
                    lifecycleSnapshot.state == LifecycleState::Degraded) {
                    res.memoryUsageMb = 0.0;
                    res.cpuUsagePercent = 0.0;
                }
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
        }
        if (!metrics_ && state_) {
            // Align boolean readiness with lifecycle readiness in non-metrics path
            try {
                auto lifecycleSnapshot =
                    lifecycle_ ? lifecycle_->getLifecycleSnapshot() : LifecycleSnapshot{};
                res.ready = (lifecycleSnapshot.state == LifecycleState::Ready);
            } catch (...) { // NOLINT(bugprone-empty-catch)
                res.ready = false;
            }
            res.readinessStates[std::string(readiness::kIpcServer)] =
                state_->readiness.ipcServerReady.load();
            res.readinessStates[std::string(readiness::kContentStore)] =
                state_->readiness.contentStoreReady.load();
            res.readinessStates[std::string(readiness::kDatabase)] =
                state_->readiness.databaseReady.load();
            res.readinessStates[std::string(readiness::kMetadataRepo)] =
                state_->readiness.metadataRepoReady.load();
            res.readinessStates[std::string(readiness::kSearchEngine)] =
                state_->readiness.searchEngineReady.load();
            res.readinessStates[std::string(readiness::kModelProvider)] =
                state_->readiness.modelProviderReady.load();
            res.readinessStates[std::string(readiness::kVectorIndex)] =
                state_->readiness.vectorIndexReady.load();
            res.readinessStates[std::string(readiness::kVectorDb)] =
                state_->readiness.vectorDbReady.load();
            res.readinessStates[std::string(readiness::kPlugins)] =
                state_->readiness.pluginsReady.load();
            try {
                if (state_) {
                    res.vectorDbInitAttempted =
                        state_->readiness.vectorDbInitAttempted.load(std::memory_order_relaxed);
                    res.vectorDbReady =
                        state_->readiness.vectorDbReady.load(std::memory_order_relaxed);
                    res.vectorDbDim = state_->readiness.vectorDbDim.load(std::memory_order_relaxed);
                    res.readinessStates[std::string(readiness::kVectorDbInitAttempted)] =
                        res.vectorDbInitAttempted;
                    res.readinessStates[std::string(readiness::kVectorDbReady)] = res.vectorDbReady;
                    res.readinessStates[std::string(readiness::kVectorDbDim)] =
                        (res.vectorDbDim > 0);
                }
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
            // Read vector index / DB readiness from atomics — these are kept
            // current by VectorSystemManager and VectorIndexCoordinator on state
            // transitions. Status path never calls into live VDB handles (which
            // can contend with rebuild mutexes during PQ builds).
            bool vectorBackendUsable = false;
            if (state_) {
                res.readinessStates[std::string(readiness::kVectorIndex)] =
                    state_->readiness.vectorIndexReady.load(std::memory_order_relaxed);
                res.vectorDbInitAttempted =
                    state_->readiness.vectorDbInitAttempted.load(std::memory_order_relaxed);
                res.vectorDbReady = state_->readiness.vectorDbReady.load(std::memory_order_relaxed);
                res.vectorDbDim = state_->readiness.vectorDbDim.load(std::memory_order_relaxed);
                const bool providerReady =
                    state_->readiness.modelProviderReady.load(std::memory_order_relaxed);
                vectorBackendUsable =
                    dispatch::compute_vector_backend_usable(res.vectorDbDim > 0, providerReady);
            }

            try {
                res.readinessStates[std::string(readiness::kVectorDb)] = res.vectorDbReady;
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
            try {
                const bool lexicalReady =
                    res.readinessStates[std::string(readiness::kSearchEngine)];
                const bool hybridUsable = lexicalReady && vectorBackendUsable;
                res.readinessStates[std::string(readiness::kSearchEngineLexicalReady)] =
                    lexicalReady;
                res.readinessStates[std::string(readiness::kSearchEngineVectorUsable)] =
                    vectorBackendUsable;
                res.readinessStates[std::string(readiness::kSearchEngineHybridUsable)] =
                    hybridUsable;
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }

            if (serviceManager_) {
                try {
                    const auto searchSnapshot = serviceManager_->getSearchEngineFsmSnapshot();
                    const bool searchReady = searchSnapshot.state == SearchEngineState::Ready;
                    res.readinessStates[std::string(readiness::kSearchEngine)] = searchReady;
                    res.readinessStates[std::string(readiness::kSearchEngineLexicalReady)] =
                        searchReady;
                    res.readinessStates[std::string(readiness::kSearchEngineHybridUsable)] =
                        searchReady && vectorBackendUsable;
                } catch (...) { // NOLINT(bugprone-empty-catch)
                }
            }

            try {
                if (serviceManager_) {
                    const auto contentExtractorCount =
                        serviceManager_->getContentExtractors().size();
                    const auto entityExtractorCount = serviceManager_->entityExtractorCount();
                    const bool titleExtractorReady = serviceManager_->hasTitleExtractor();
                    std::size_t skippedPlugins = 0;
                    if (auto* abi = serviceManager_->getAbiPluginHost()) {
                        skippedPlugins = abi->getLastScanSkips().size();
                    }

                    res.requestCounts[std::string(metrics::kContentExtractorsLoaded)] =
                        contentExtractorCount;
                    res.requestCounts[std::string(metrics::kEntityExtractorsLoaded)] =
                        entityExtractorCount;
                    res.requestCounts[std::string(metrics::kTitleExtractorEnabled)] =
                        titleExtractorReady ? 1 : 0;
                    res.requestCounts[std::string(metrics::kPluginSkippedCount)] = skippedPlugins;

                    res.readinessStates[std::string(readiness::kContentExtractorsReady)] =
                        contentExtractorCount > 0;
                }
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
        }
        if (includeExtendedStatus) {
            // Derive search-degraded from the readiness atomic instead of dereferencing
            // the live engine — the engine shared_ptr read takes SearchEngineManager's
            // shared_lock which can briefly contend with rebuild completions.
            const bool searchDegraded =
                !(state_ && state_->readiness.searchEngineReady.load(std::memory_order_relaxed));
            res.readinessStates[std::string(readiness::kSearchEngineDegraded)] = searchDegraded;
        }
        // NOTE: Vector diagnostics are now collected via DaemonMetrics background thread
        // and read from the snapshot above (lines 81-92). This avoids blocking the status
        // request path. See MetricsSnapshot::vectorEmbeddingsAvailable, vectorScoringEnabled,
        // and searchEngineBuildReason fields.
        try {
            auto lifecycleSnapshot =
                lifecycle_ ? lifecycle_->getLifecycleSnapshot() : LifecycleSnapshot{};
            switch (lifecycleSnapshot.state) {
                case LifecycleState::Ready:
                    res.overallStatus = "ready";
                    res.lifecycleState = "ready";
                    break;
                case LifecycleState::Degraded:
                    res.overallStatus = "degraded";
                    res.lifecycleState = "degraded";
                    break;
                case LifecycleState::Failed:
                    res.overallStatus = "failed";
                    res.lifecycleState = "failed";
                    break;
                case LifecycleState::Stopping:
                    res.overallStatus = "stopping";
                    res.lifecycleState = "stopping";
                    break;
                case LifecycleState::Stopped:
                    res.overallStatus = "stopped";
                    res.lifecycleState = "stopped";
                    break;
                case LifecycleState::Unknown:
                default:
                    res.overallStatus = "initializing";
                    res.lifecycleState = "initializing";
                    break;
            }
            if (!lifecycleSnapshot.lastError.empty()) {
                res.lastError = lifecycleSnapshot.lastError;
            }
        } catch (...) { // NOLINT(bugprone-empty-catch)
            // Fallback: preserve lowercase normalization
            res.overallStatus = state_->readiness.bootstrapStatus();
            for (auto& c : res.overallStatus)
                c = static_cast<char>(std::tolower(c));
            res.lifecycleState = res.overallStatus;
        }
        if (includeExtendedStatus) {
            // Populate typed provider details only for detailed status.
            try {
                res.providers =
                    yams::daemon::dispatch::build_typed_providers(serviceManager_, state_);
                spdlog::debug("[StatusRequest] built {} providers", res.providers.size());
                for (const auto& p : res.providers) {
                    spdlog::debug(
                        "[StatusRequest]   provider: name='{}' ready={} degraded={} isProvider={}",
                        p.name, p.ready, p.degraded, p.isProvider);
                }
            } catch (const std::exception& e) {
                spdlog::warn("[StatusRequest] Exception building providers: {}", e.what());
            } catch (...) { // NOLINT(bugprone-empty-catch)
                spdlog::warn("[StatusRequest] Unknown exception building providers");
            }
            // Populate skipped plugin diagnostics from last scan (if available)
            try {
                if (serviceManager_) {
                    if (auto* abi = serviceManager_->getAbiPluginHost()) {
                        for (const auto& pr : abi->getLastScanSkips()) {
                            StatusResponse::PluginSkipInfo s;
                            s.path = pr.first.string();
                            s.reason = pr.second;
                            res.skippedPlugins.push_back(std::move(s));
                        }
                    }
                }
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
        }
        if (!metrics_) {
            try {
                auto lifecycleSnapshot =
                    lifecycle_ ? lifecycle_->getLifecycleSnapshot() : LifecycleSnapshot{};
                if (lifecycleSnapshot.state == LifecycleState::Ready ||
                    lifecycleSnapshot.state == LifecycleState::Degraded) {
                    auto snap = FsmMetricsRegistry::instance().snapshot();
                    res.fsmTransitions = snap.transitions;
                    res.fsmHeaderReads = snap.headerReads;
                    res.fsmPayloadReads = snap.payloadReads;
                    res.fsmPayloadWrites = snap.payloadWrites;
                    res.fsmBytesSent = snap.bytesSent;
                    res.fsmBytesReceived = snap.bytesReceived;
                    auto msnap = MuxMetricsRegistry::instance().snapshot();
                    res.muxActiveHandlers = msnap.activeHandlers;
                    res.muxQueuedBytes = msnap.queuedBytes;
                    res.muxWriterBudgetBytes = msnap.writerBudgetBytes;
                    // Pool sizes via FSM metrics
                    try {
                        auto fs = FsmMetricsRegistry::instance().snapshot();
                        res.ipcPoolSize = fs.ipcPoolSize;
                        res.ioPoolSize = fs.ioPoolSize;
                    } catch (...) { // NOLINT(bugprone-empty-catch)
                    }
                }
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
        }
        if (!metrics_) {
            try {
                auto lifecycleSnapshot =
                    lifecycle_ ? lifecycle_->getLifecycleSnapshot() : LifecycleSnapshot{};
                if (lifecycleSnapshot.state == LifecycleState::Ready ||
                    lifecycleSnapshot.state == LifecycleState::Degraded) {
                    std::size_t threads = 0, active = 0, queued = 0;
                    if (serviceManager_) {
                        threads = serviceManager_->getWorkerThreads();
                        active = serviceManager_->getWorkerActive();
                        queued = 0;
                    } else {
                        threads = std::max(1u, TuneAdvisor::hardwareConcurrency());
                    }
                    res.requestCounts[std::string(metrics::kWorkerThreads)] = threads;
                    res.requestCounts[std::string(metrics::kWorkerActive)] = active;
                    res.requestCounts[std::string(metrics::kWorkerQueued)] = queued;
                    // PBI-040, task 040-1: Populate postIngestQueueDepth in non-metrics path
                    if (serviceManager_) {
                        if (auto piq = serviceManager_->getPostIngestQueue()) {
                            res.postIngestQueueDepth = static_cast<uint32_t>(piq->size());
                        }
                    }
                }
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
        }

        if (includeExtendedStatus) {
            // Repair metrics should remain available in detailed status and fallback paths.
            try {
                if (state_) {
                    const bool repairRunning =
                        state_->stats.repairRunning.load(std::memory_order_relaxed) ||
                        (serviceManager_ && serviceManager_->getRepairServiceShared() != nullptr);
                    res.requestCounts[std::string(metrics::kRepairQueueDepth)] =
                        state_->stats.repairQueueDepth.load(std::memory_order_relaxed);
                    res.requestCounts[std::string(metrics::kRepairBatchesAttempted)] =
                        state_->stats.repairBatchesAttempted.load(std::memory_order_relaxed);
                    res.requestCounts[std::string(metrics::kRepairEmbeddingsGenerated)] =
                        state_->stats.repairEmbeddingsGenerated.load(std::memory_order_relaxed);
                    res.requestCounts[std::string(metrics::kRepairEmbeddingsSkipped)] =
                        state_->stats.repairEmbeddingsSkipped.load(std::memory_order_relaxed);
                    res.requestCounts[std::string(metrics::kRepairFailedOperations)] =
                        state_->stats.repairFailedOperations.load(std::memory_order_relaxed);
                    res.requestCounts[std::string(metrics::kRepairIdleTicks)] =
                        state_->stats.repairIdleTicks.load(std::memory_order_relaxed);
                    res.requestCounts[std::string(metrics::kRepairBusyTicks)] =
                        state_->stats.repairBusyTicks.load(std::memory_order_relaxed);
                    res.requestCounts[std::string(metrics::kRepairTotalBacklog)] =
                        state_->stats.repairTotalBacklog.load(std::memory_order_relaxed);
                    res.requestCounts[std::string(metrics::kRepairProcessed)] =
                        state_->stats.repairProcessed.load(std::memory_order_relaxed);
                    res.requestCounts[std::string(metrics::kRepairPathTreeRepaired)] =
                        state_->stats.repairPathTreeRepaired.load(std::memory_order_relaxed);
                    const auto opCode =
                        state_->stats.repairCurrentOperationCode.load(std::memory_order_relaxed);
                    res.requestCounts[std::string(metrics::kRepairCurrentOperationCode)] = opCode;
                    uint64_t elapsedMs = 0;
                    const auto startedMs = state_->stats.repairCurrentOperationStartedMs.load(
                        std::memory_order_relaxed);
                    if (opCode > 0 && startedMs > 0) {
                        const auto nowMs = static_cast<uint64_t>(
                            std::chrono::duration_cast<std::chrono::milliseconds>(
                                std::chrono::steady_clock::now().time_since_epoch())
                                .count());
                        elapsedMs = nowMs > startedMs ? nowMs - startedMs : 0;
                    }
                    res.requestCounts[std::string(metrics::kRepairCurrentOperationElapsedMs)] =
                        elapsedMs;
                    res.requestCounts[std::string(metrics::kRepairRunning)] = repairRunning ? 1 : 0;
                    res.requestCounts[std::string(metrics::kRepairInProgress)] =
                        state_->stats.repairInProgress.load(std::memory_order_relaxed) ? 1 : 0;
                    res.readinessStates[std::string(readiness::kRepairService)] = repairRunning;
                }
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
        }

        // Only published when true: a false entry would read as "not ready" to clients that
        // list every non-ready key.
        if (!yams::config::resolve_vector_environment().enabled) {
            res.readinessStates[std::string(readiness::kVectorDbDisabled)] = true;
        }

        // Keep canonical readiness keys stable for clients/tests even when
        // specific FSM snapshots are unavailable in a given code path.
        const std::pair<std::string_view, bool> defaultReadiness[] = {
            {readiness::kEmbeddingReady, false},
            {readiness::kEmbeddingDegraded, false},
            {readiness::kPluginsReady, false},
            {readiness::kPluginsDegraded, false},
            {readiness::kRepairService, false},
            {readiness::kSearchEngineBuildReasonInitial, false},
            {readiness::kSearchEngineBuildReasonRebuild, false},
            {readiness::kSearchEngineBuildReasonDegraded, false},
            {readiness::kVectorDbInitAttempted, false},
            {readiness::kVectorDbReady, false},
            {readiness::kVectorDbDim, false},
            {readiness::kSearchEngineLexicalEnhancementConfigured, false},
            {readiness::kSearchEngineLexicalEnhancementReady, false},
            {readiness::kSearchEngineLexicalEnhancementBuilding, false},
            {readiness::kSearchEngineFragmentGeometryReady, false},
        };
        for (const auto& [key, value] : defaultReadiness) {
            res.readinessStates.try_emplace(std::string(key), value);
        }
        if (auto it = res.readinessStates.find(std::string(readiness::kSearchEngineLexicalReady));
            it == res.readinessStates.end()) {
            const bool lexicalReady = res.readinessStates[std::string(readiness::kSearchEngine)];
            // vector_usable = backend is functional (dim known + provider ready),
            // NOT "DB has rows" (that is vector_db_ready).
            const bool dimKnown = res.readinessStates[std::string(readiness::kVectorDbDim)];
            const bool providerReady = res.readinessStates[std::string(readiness::kModelProvider)];
            const bool vectorBackendUsable =
                dispatch::compute_vector_backend_usable(dimKnown, providerReady);
            res.readinessStates.emplace(std::string(readiness::kSearchEngineLexicalReady),
                                        lexicalReady);
            res.readinessStates.emplace(std::string(readiness::kSearchEngineVectorUsable),
                                        vectorBackendUsable);
            res.readinessStates.emplace(std::string(readiness::kSearchEngineHybridUsable),
                                        lexicalReady && vectorBackendUsable);
        }

        if (serviceManager_) {
            try {
                const auto freshness = serviceManager_->getIndexFreshnessSnapshot();
                res.readinessStates[std::string(
                    readiness::kSearchEngineLexicalEnhancementConfigured)] =
                    freshness.simeonLexicalConfigured;
                res.readinessStates[std::string(readiness::kSearchEngineLexicalEnhancementReady)] =
                    freshness.simeonLexicalReady;
                res.readinessStates[std::string(
                    readiness::kSearchEngineLexicalEnhancementBuilding)] =
                    freshness.simeonLexicalBuilding;
                res.readinessStates[std::string(readiness::kSearchEngineFragmentGeometryReady)] =
                    freshness.simeonFragmentGeometryReady;
                res.requestCounts["status_search_engine_lexical_enhancement_configured"] =
                    freshness.simeonLexicalConfigured ? 1u : 0u;
                res.requestCounts["status_search_engine_lexical_enhancement_ready"] =
                    freshness.simeonLexicalReady ? 1u : 0u;
                res.requestCounts["status_search_engine_lexical_enhancement_building"] =
                    freshness.simeonLexicalBuilding ? 1u : 0u;
                res.requestCounts["status_search_engine_fragment_geometry_ready"] =
                    freshness.simeonFragmentGeometryReady ? 1u : 0u;
                res.requestCounts["status_search_engine_lexical_enhancement_doc_count"] =
                    freshness.simeonLexicalDocCount;
                res.requestCounts["status_search_engine_lexical_enhancement_concept_count"] =
                    freshness.simeonLexicalConceptCount;
                res.requestCounts
                    ["status_search_engine_lexical_enhancement_concept_mining_enabled"] =
                    freshness.simeonLexicalConceptMiningEnabled ? 1u : 0u;
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }

            try {
                auto topo = serviceManager_->getTopologyTelemetrySnapshot();
                res.readinessStates[std::string(readiness::kTopologyArtifactsFresh)] =
                    topo.artifactsFresh;
                res.readinessStates[std::string(readiness::kTopologyRebuildRunning)] =
                    topo.rebuildRunning;
            } catch (...) { // NOLINT(bugprone-empty-catch)
            }
        }

        // Proto status transport still omits several newer structured fields.
        // Mirror them into requestCounts so clients/benchmarks can recover the
        // values until the proto schema is expanded.
        res.requestCounts["status_max_connections"] = res.maxConnections;
        res.requestCounts["status_connection_slots_free"] = res.connectionSlotsFree;
        res.requestCounts["status_oldest_connection_age_s"] = res.oldestConnectionAge;
        res.requestCounts["status_forced_close_count"] = res.forcedCloseCount;
        res.requestCounts["status_mux_writer_budget_bytes"] = res.muxWriterBudgetBytes;
        res.requestCounts["status_ipc_pool_size"] = res.ipcPoolSize;
        res.requestCounts["status_io_pool_size"] = res.ioPoolSize;
        res.requestCounts["status_retry_after_ms"] = res.retryAfterMs;
        const auto rawRssBytes = res.governorRssBytes;
        if (rawRssBytes > 0) {
            res.requestCounts["status_rss_bytes"] = static_cast<size_t>(rawRssBytes);
        }

        if (includeExtendedStatus && !metrics_ && serviceManager_) {
            const auto& policy = serviceManager_->getConfig().diskPressure;
            res.requestCounts[std::string(metrics::kStorageWarningFreePercentBp)] =
                static_cast<size_t>(std::lround(policy.warningFreePercent * 100.0));
            res.requestCounts[std::string(metrics::kStoragePressureLevel)] =
                static_cast<size_t>(storage::DiskPressureLevel::Unknown);
            setUint64Metric(res, metrics::kStorageWriteAdmissionBytesLow,
                            metrics::kStorageWriteAdmissionBytesHigh,
                            policy.minimumWriteAdmissionBytes);
            setUint64Metric(res, metrics::kStorageEmergencyReserveBytesLow,
                            metrics::kStorageEmergencyReserveBytesHigh,
                            policy.emergencyReserveBytes);
        }
    } catch (...) { // NOLINT(bugprone-empty-catch)
        StatusResponse fallback;
        fallback.running = true;
        fallback.ready = false;
        fallback.uptimeSeconds = 0;
        fallback.requestsProcessed = 0;
        fallback.activeConnections = 0;
        fallback.memoryUsageMb = 0;
        fallback.cpuUsagePercent = 0;
        fallback.version = YAMS_VERSION_STRING;
        // Normalize lowercase to preserve client readiness derivations
        fallback.overallStatus = "starting";
        co_return fallback;
    }
    co_return finalizeStatusResponse();
}

boost::asio::awaitable<Response>
RequestDispatcher::handleGetStatsRequest(const GetStatsRequest& req) {
    try {
        GetStatsResponse response;
        response.totalDocuments = 0;
        response.totalSize = 0;
        response.indexedDocuments = 0;
        response.vectorIndexSize = 0;
        response.compressionRatio = 0.0;
        // Always include defaults for keys expected by tests/clients
        response.additionalStats["wal_active_transactions"] = "0";
        response.additionalStats["wal_pending_entries"] = "0";
        // Populate plugins_json with actual plugin data including interfaces
        {
            auto [pluginsJson, pluginsCount] =
                yams::daemon::dispatch::build_plugins_json(serviceManager_);
            response.additionalStats["plugins_loaded"] = std::to_string(pluginsCount);
            response.additionalStats["plugins_json"] = pluginsJson;
        }
        try {
            if (serviceManager_) {
                if (auto metaRepo = serviceManager_->getMetadataRepo()) {
                    if (auto totalResult = metaRepo->getDocumentCount(); totalResult) {
                        response.totalDocuments =
                            static_cast<size_t>(std::max<int64_t>(totalResult.value(), 0));
                    }
                    if (auto indexedResult = metaRepo->getIndexedDocumentCount(); indexedResult) {
                        response.indexedDocuments =
                            static_cast<size_t>(std::max<int64_t>(indexedResult.value(), 0));
                    }
                    if (auto corpusResult = metaRepo->getCorpusStats(); corpusResult) {
                        response.totalSize = static_cast<size_t>(
                            std::max<int64_t>(corpusResult.value().totalSizeBytes, 0));
                    }
                }
            }
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
        // Internal bus + tuning toggles (doctor hints)
        try {
            response.additionalStats["tuning_use_internal_bus_for_repair"] =
                TuneAdvisor::useInternalBusForRepair() ? "true" : "false";
            response.additionalStats["tuning_use_internal_bus_for_post_ingest"] =
                TuneAdvisor::useInternalBusForPostIngest() ? "true" : "false";
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
        try {
            auto& bus = InternalEventBus::instance();
            response.additionalStats[std::string(metrics::kBusEmbedQueued)] =
                std::to_string(bus.embedQueued());
            response.additionalStats[std::string(metrics::kBusEmbedConsumed)] =
                std::to_string(bus.embedConsumed());
            response.additionalStats[std::string(metrics::kBusEmbedDropped)] =
                std::to_string(bus.embedDropped());
            response.additionalStats[std::string(metrics::kBusEmbedPreparedDocsQueued)] =
                std::to_string(bus.embedPreparedDocsQueued());
            response.additionalStats[std::string(metrics::kBusEmbedPreparedChunksQueued)] =
                std::to_string(bus.embedPreparedChunksQueued());
            response.additionalStats[std::string(metrics::kBusEmbedHashOnlyDocsQueued)] =
                std::to_string(bus.embedHashOnlyDocsQueued());
            response.additionalStats[std::string(metrics::kBusPostQueued)] =
                std::to_string(bus.postQueued());
            response.additionalStats[std::string(metrics::kBusPostConsumed)] =
                std::to_string(bus.postConsumed());
            response.additionalStats[std::string(metrics::kBusPostDropped)] =
                std::to_string(bus.postDropped());
            response.additionalStats["bus_kg_queued"] = std::to_string(bus.kgQueued());
            response.additionalStats["bus_kg_dropped"] = std::to_string(bus.kgDropped());
            response.additionalStats["bus_kg_consumed"] = std::to_string(bus.kgConsumed());
            response.additionalStats["bus_entity_queued"] = std::to_string(bus.entityQueued());
            response.additionalStats["bus_entity_dropped"] = std::to_string(bus.entityDropped());
            response.additionalStats["bus_entity_consumed"] = std::to_string(bus.entityConsumed());
            response.additionalStats["bus_title_queued"] = std::to_string(bus.titleQueued());
            response.additionalStats["bus_title_dropped"] = std::to_string(bus.titleDropped());
            response.additionalStats["bus_title_consumed"] = std::to_string(bus.titleConsumed());
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
        // Embedding service metrics (in-flight jobs being processed)
        try {
            if (serviceManager_) {
                response.additionalStats["embed_in_flight"] =
                    std::to_string(serviceManager_->getEmbeddingInFlightJobs());
                response.additionalStats["embed_svc_queued"] =
                    std::to_string(serviceManager_->getEmbeddingQueuedJobs());
                response.additionalStats["embed_semantic_edges_created"] =
                    std::to_string(serviceManager_->getEmbeddingSemanticEdgesCreated());
                response.additionalStats["embed_semantic_docs_processed"] =
                    std::to_string(serviceManager_->getEmbeddingSemanticDocsProcessed());
                response.additionalStats["embed_semantic_update_errors"] =
                    std::to_string(serviceManager_->getEmbeddingSemanticUpdateErrors());
                if (auto piq = serviceManager_->getPostIngestQueue()) {
                    response.additionalStats["post_kg_queue_depth"] =
                        std::to_string(piq->kgQueueDepth());
                    response.additionalStats["post_entity_queue_depth"] =
                        std::to_string(piq->entityQueueDepth());
                    response.additionalStats["post_title_queue_depth"] =
                        std::to_string(piq->titleQueueDepth());
                    response.additionalStats["post_title_nl_docs_processed"] =
                        std::to_string(piq->titleNlDocsProcessed());
                    response.additionalStats["post_title_nl_docs_with_entities"] =
                        std::to_string(piq->titleNlDocsWithEntities());
                    response.additionalStats["post_title_nl_entities_extracted"] =
                        std::to_string(piq->titleNlEntitiesExtracted());
                    response.additionalStats["post_deferred_doc_entities_queued"] =
                        std::to_string(piq->deferredDocEntitiesQueued());
                    response.additionalStats["post_deferred_doc_entity_queue_failures"] =
                        std::to_string(piq->deferredDocEntityQueueFailures());
                    response.additionalStats["post_segment_nodes_created"] =
                        std::to_string(piq->segmentNodesCreated());
                    response.additionalStats["post_segment_edges_created"] =
                        std::to_string(piq->segmentEdgesCreated());
                    response.additionalStats["post_entity_segment_edges_created"] =
                        std::to_string(piq->entitySegmentEdgesCreated());
                    response.additionalStats["post_body_segment_nodes_created"] =
                        std::to_string(piq->bodySegmentNodesCreated());
                    response.additionalStats["post_body_entity_segment_edges_created"] =
                        std::to_string(piq->bodyEntitySegmentEdgesCreated());
                }
                if (auto wc = serviceManager_->getWriteCoordinator()) {
                    auto stats = wc->getStats();
                    response.additionalStats["write_queue_depth"] =
                        std::to_string(wc->queuedBatches());
                    response.additionalStats["write_in_flight"] = std::to_string(wc->inFlight());
                    response.additionalStats["write_queue_capacity"] =
                        std::to_string(wc->channelCapacity());
                    response.additionalStats["write_queue_depth_max"] =
                        std::to_string(stats.maxQueueDepth);
                    response.additionalStats["write_queue_capacity_rejections"] =
                        std::to_string(stats.capacityRejections);
                    response.additionalStats["write_queue_forced_over_capacity"] =
                        std::to_string(stats.forcedEnqueuesOverCapacity);
                    response.additionalStats["kg_write_batches_enqueued"] =
                        std::to_string(stats.batchesEnqueued);
                    response.additionalStats["kg_write_batches_committed"] =
                        std::to_string(stats.batchesCommitted);
                    response.additionalStats["kg_write_documents_processed"] =
                        std::to_string(stats.documentsInserted);
                    response.additionalStats["kg_write_doc_entities_inserted"] =
                        std::to_string(stats.docEntitiesAdded);
                    response.additionalStats["kg_write_deferred_doc_entities_skipped"] =
                        std::to_string(0);
                    response.additionalStats["write_metadata_entries_set"] =
                        std::to_string(stats.metadataEntriesSet);
                    response.additionalStats["write_extraction_statuses_updated"] =
                        std::to_string(stats.extractionStatusesUpdated);
                    response.additionalStats["write_embedding_statuses_updated"] =
                        std::to_string(stats.embeddingStatusesUpdated);
                    response.additionalStats["kg_write_edges_deleted"] =
                        std::to_string(stats.edgesDeleted);
                    response.additionalStats["kg_write_nodes_deleted"] =
                        std::to_string(stats.nodesDeleted);
                    response.additionalStats["kg_write_doc_entities_deleted"] =
                        std::to_string(stats.docEntitiesDeleted);
                    response.additionalStats["write_max_batch_apply_ms"] =
                        std::to_string(stats.maxBatchApplyMs);
                    response.additionalStats["write_max_batch_queue_wait_ms"] =
                        std::to_string(stats.maxBatchQueueWaitMs);
                    response.additionalStats["write_max_batch_excess_queue_wait_ms"] =
                        std::to_string(stats.maxBatchExcessQueueWaitMs);
                    std::string hotspotSummary;
                    for (std::size_t i = 0; i < stats.hotSources.size(); ++i) {
                        const auto& h = stats.hotSources[i];
                        if (i > 0)
                            hotspotSummary += ";";
                        hotspotSummary +=
                            h.source + "|ops=" + std::to_string(h.ops) +
                            "|batches=" + std::to_string(h.batches) +
                            "|apply_ms=" + std::to_string(h.totalApplyMs) +
                            "|max_apply_ms=" + std::to_string(h.maxApplyMs) +
                            "|max_wait_ms=" + std::to_string(h.maxQueueWaitMs) +
                            "|max_excess_wait_ms=" + std::to_string(h.maxExcessQueueWaitMs) +
                            "|errors=" + std::to_string(h.errors);
                    }
                    response.additionalStats["write_hot_sources"] = std::move(hotspotSummary);
                }
                if (auto piq = serviceManager_->getPostIngestQueue()) {
                    const auto snapshot = piq->metricsSnapshot();
                    for (const auto& [phase, timing] : snapshot.timings) {
                        const auto prefix = std::string{"post_timing_"} + phase;
                        response.additionalStats[prefix + "_calls"] = std::to_string(timing.calls);
                        response.additionalStats[prefix + "_total_ms"] =
                            std::to_string(timing.totalMs);
                        response.additionalStats[prefix + "_max_ms"] = std::to_string(timing.maxMs);
                    }
                }
            }
            populateSemanticTopologyStats(response, serviceManager_, req.includeHealth);
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
        // Minimal readiness hint (align to lifecycle readiness)
        bool notReady = true;
        try {
            auto lifecycleSnapshot =
                lifecycle_ ? lifecycle_->getLifecycleSnapshot() : LifecycleSnapshot{};
            if (lifecycleSnapshot.state == LifecycleState::Ready ||
                lifecycleSnapshot.state == LifecycleState::Degraded) {
                notReady = false;
            }
        } catch (...) { // NOLINT(bugprone-empty-catch)
            notReady = true;
        }
        response.additionalStats["not_ready"] =
            notReady ? std::string{"true"} : std::string{"false"};
        // IPC acceptor recovery counter (macOS AF_UNIX EINVAL recovery)
        try {
            if (state_) {
                auto v = state_->stats.ipcEinvalRebuilds.load(std::memory_order_relaxed);
                response.additionalStats["einval_rebuilds"] = std::to_string(v);
            }
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
        // Populate vector metrics from DaemonMetrics snapshot when available
        try {
            if (metrics_) {
                metrics_->refresh();
                auto snap = metrics_->getSnapshot();
                if (!snap) {
                    // Fallback: leave defaults if snapshot is null
                    co_return response;
                }
                response.vectorIndexSize = snap->vectorDbSizeBytes;
                if (snap->vectorRowsExact > 0)
                    response.additionalStats["vector_rows"] = std::to_string(snap->vectorRowsExact);
                response.additionalStats[std::string(metrics::kDbWritePoolAvailable)] =
                    std::to_string(static_cast<size_t>(snap->dbWritePoolAvailable ? 1 : 0));
                response.additionalStats[std::string(metrics::kDbWritePoolTotalConnections)] =
                    std::to_string(snap->dbWritePoolTotalConnections);
                response.additionalStats[std::string(metrics::kDbWritePoolAvailableConnections)] =
                    std::to_string(snap->dbWritePoolAvailableConnections);
                response.additionalStats[std::string(metrics::kDbWritePoolActiveConnections)] =
                    std::to_string(snap->dbWritePoolActiveConnections);
                response.additionalStats[std::string(metrics::kDbWritePoolWaitingRequests)] =
                    std::to_string(snap->dbWritePoolWaitingRequests);
                response.additionalStats[std::string(metrics::kDbWritePoolMaxObservedWaiting)] =
                    std::to_string(snap->dbWritePoolMaxObservedWaiting);
                response.additionalStats[std::string(metrics::kDbWritePoolTotalWaitMicros)] =
                    std::to_string(snap->dbWritePoolTotalWaitMicros);
                response.additionalStats[std::string(metrics::kDbWritePoolTimeoutCount)] =
                    std::to_string(snap->dbWritePoolTimeoutCount);
                response.additionalStats[std::string(metrics::kDbWritePoolFailedAcquisitions)] =
                    std::to_string(snap->dbWritePoolFailedAcquisitions);
                response.additionalStats[std::string(metrics::kDbWritePoolSlowHolders)] =
                    std::to_string(snap->dbWritePoolSlowHolders);
                response.additionalStats[std::string(metrics::kDbWritePoolMaxHolderMicros)] =
                    std::to_string(snap->dbWritePoolMaxHolderMicros);

                response.additionalStats[std::string(metrics::kDbReadPoolAvailable)] =
                    std::to_string(static_cast<size_t>(snap->dbReadPoolAvailable ? 1 : 0));
                response.additionalStats[std::string(metrics::kDbReadPoolTotalConnections)] =
                    std::to_string(snap->dbReadPoolTotalConnections);
                response.additionalStats[std::string(metrics::kDbReadPoolAvailableConnections)] =
                    std::to_string(snap->dbReadPoolAvailableConnections);
                response.additionalStats[std::string(metrics::kDbReadPoolActiveConnections)] =
                    std::to_string(snap->dbReadPoolActiveConnections);
                response.additionalStats[std::string(metrics::kDbReadPoolWaitingRequests)] =
                    std::to_string(snap->dbReadPoolWaitingRequests);
                response.additionalStats[std::string(metrics::kDbReadPoolMaxObservedWaiting)] =
                    std::to_string(snap->dbReadPoolMaxObservedWaiting);
                response.additionalStats[std::string(metrics::kDbReadPoolTotalWaitMicros)] =
                    std::to_string(snap->dbReadPoolTotalWaitMicros);
                response.additionalStats[std::string(metrics::kDbReadPoolTimeoutCount)] =
                    std::to_string(snap->dbReadPoolTimeoutCount);
                response.additionalStats[std::string(metrics::kDbReadPoolFailedAcquisitions)] =
                    std::to_string(snap->dbReadPoolFailedAcquisitions);
                response.additionalStats[std::string(metrics::kDbReadPoolSlowHolders)] =
                    std::to_string(snap->dbReadPoolSlowHolders);
                response.additionalStats[std::string(metrics::kDbReadPoolMaxHolderMicros)] =
                    std::to_string(snap->dbReadPoolMaxHolderMicros);

                const auto vectorDbBytes = snap->vectorDbSizeBytes > 0
                                               ? static_cast<std::uint64_t>(snap->vectorDbSizeBytes)
                                               : snap->vectorPhysicalBytes;
                const auto vectorIndexBytes = snap->vectorPhysicalBytes > vectorDbBytes
                                                  ? snap->vectorPhysicalBytes - vectorDbBytes
                                                  : 0ULL;
                response.additionalStats["storage_objects_bytes"] =
                    std::to_string(snap->casPhysicalBytes);
                response.additionalStats["storage_objects_files"] =
                    std::to_string(snap->storeObjects);
                response.additionalStats["storage_refs_db_bytes"] =
                    std::to_string(snap->metadataPhysicalBytes);
                response.additionalStats["db_bytes"] = std::to_string(snap->metadataPhysicalBytes);
                response.additionalStats["vectors_db_bytes"] = std::to_string(vectorDbBytes);
                response.additionalStats["vector_index_bytes"] = std::to_string(vectorIndexBytes);
                response.additionalStats["storage_total_bytes"] =
                    std::to_string(snap->physicalTotalBytes);

                if (serviceManager_) {
                    const auto freshness = serviceManager_->getIndexFreshnessSnapshot();
                    response.additionalStats["search_engine_lexical_enhancement_configured"] =
                        freshness.simeonLexicalConfigured ? "1" : "0";
                    response.additionalStats["search_engine_lexical_enhancement_ready"] =
                        freshness.simeonLexicalReady ? "1" : "0";
                    response.additionalStats["search_engine_lexical_enhancement_building"] =
                        freshness.simeonLexicalBuilding ? "1" : "0";
                    response.additionalStats["search_engine_fragment_geometry_ready"] =
                        freshness.simeonFragmentGeometryReady ? "1" : "0";
                    response.additionalStats["search_engine_lexical_enhancement_doc_count"] =
                        std::to_string(freshness.simeonLexicalDocCount);
                    response.additionalStats["search_engine_lexical_enhancement_concept_count"] =
                        std::to_string(freshness.simeonLexicalConceptCount);
                    response.additionalStats
                        ["search_engine_lexical_enhancement_concept_mining_enabled"] =
                        freshness.simeonLexicalConceptMiningEnabled ? "1" : "0";
                    if (!freshness.simeonLexicalConfigured) {
                        response.additionalStats["search_engine_lexical_enhancement_state"] =
                            "disabled";
                    } else if (freshness.simeonLexicalBuilding) {
                        response.additionalStats["search_engine_lexical_enhancement_state"] =
                            "building";
                    } else if (freshness.simeonLexicalReady) {
                        response.additionalStats["search_engine_lexical_enhancement_state"] =
                            "ready";
                    } else {
                        response.additionalStats["search_engine_lexical_enhancement_state"] =
                            "skipped";
                    }
                }
            }
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
        // Collect corpus stats for search tuning (Phase 1: Adaptive Search Tuning)
        try {
            if (serviceManager_) {
                auto metaRepo = serviceManager_->getMetadataRepo();
                if (metaRepo) {
                    auto statsResult = metaRepo->getCorpusStats();
                    if (statsResult) {
                        auto corpusJson = statsResult.value().toJson();
                        response.additionalStats["corpus_stats"] = corpusJson.dump();
                        response.additionalStats["kg_doc_entities_total"] =
                            std::to_string(statsResult.value().symbolCount);
                    }
                }
            }
        } catch (...) { // NOLINT(bugprone-empty-catch)
        }
        (void)req; // unused otherwise
        co_return response;
    } catch (...) { // NOLINT(bugprone-empty-catch)
        GetStatsResponse response;
        response.additionalStats["wal_active_transactions"] = "0";
        response.additionalStats["wal_pending_entries"] = "0";
        response.additionalStats["plugins_loaded"] = "0";
        response.additionalStats["plugins_json"] = "[]";
        response.additionalStats["not_ready"] = "true";
        co_return response;
    }
}

} // namespace yams::daemon
