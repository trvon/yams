#pragma once

#include <array>
#include <cstdint>
#include <string_view>

namespace yams::daemon::metrics {

// Vector metrics
constexpr std::string_view kVectorEmbeddingsAvailable = "vector_embeddings_available";
constexpr std::string_view kVectorScoringEnabled = "vector_scoring_enabled";

// Ingest Worker metrics
constexpr std::string_view kWorkerThreads = "worker_threads";
constexpr std::string_view kWorkerActive = "worker_active";
constexpr std::string_view kWorkerQueued = "worker_queued";

// Post-Ingest Queue metrics
constexpr std::string_view kPostIngestThreads = "post_ingest_threads";
constexpr std::string_view kPostIngestQueued = "post_ingest_queued";
constexpr std::string_view kPostIngestInflight = "post_ingest_inflight";
constexpr std::string_view kPostIngestCapacity = "post_ingest_capacity";
constexpr std::string_view kPostIngestProcessed = "post_ingest_processed";
constexpr std::string_view kPostIngestFailed = "post_ingest_failed";
constexpr std::string_view kPostIngestLatencyEma = "post_ingest_latency_ms_ema";
constexpr std::string_view kPostIngestRateEma = "post_ingest_rate_sec_ema";
constexpr std::string_view kPostIngestBackpressureRejects = "post_ingest_backpressure_rejects";

// RPC Channel metrics
constexpr std::string_view kPostIngestRpcQueued = "post_ingest_rpc_queued";
constexpr std::string_view kPostIngestRpcCapacity = "post_ingest_rpc_capacity";
constexpr std::string_view kPostIngestRpcMaxPerBatch = "post_ingest_rpc_max_per_batch";

// Extraction Stage metrics
constexpr std::string_view kExtractionInflight = "extraction_inflight";
constexpr std::string_view kPostExtractionLimit = "post_extraction_limit";

// Knowledge Graph Stage metrics
constexpr std::string_view kKgQueued = "kg_queued";
constexpr std::string_view kKgDropped = "kg_dropped";
constexpr std::string_view kKgConsumed = "kg_consumed";
constexpr std::string_view kKgInflight = "kg_inflight";
constexpr std::string_view kKgQueueDepth = "kg_queue_depth";
constexpr std::string_view kPostKgLimit = "post_kg_limit";
constexpr std::string_view kKgJobsCapacity = "kg_jobs_capacity";
constexpr std::string_view kKgJobsFillPct = "kg_jobs_fill_pct";

// Symbol Stage metrics

// Enrich (combined entity+title) metrics
constexpr std::string_view kPostEnrichLimit = "post_enrich_limit";
constexpr std::string_view kEnrichInflight = "enrich_inflight";
constexpr std::string_view kEnrichQueueDepth = "enrich_queue_depth";

// Entity Stage metrics
constexpr std::string_view kEntityQueued = "entity_queued";
constexpr std::string_view kEntityDropped = "entity_dropped";
constexpr std::string_view kEntityConsumed = "entity_consumed";
constexpr std::string_view kEntityInflight = "entity_in_flight";
constexpr std::string_view kEntityQueueDepth = "entity_queue_depth";
constexpr std::string_view kPostEntityLimit = "post_entity_limit";

// Title Stage metrics
constexpr std::string_view kTitleQueued = "title_queued";
constexpr std::string_view kTitleDropped = "title_dropped";
constexpr std::string_view kTitleConsumed = "title_consumed";
constexpr std::string_view kTitleInflight = "title_inflight";
constexpr std::string_view kTitleQueueDepth = "title_queue_depth";
constexpr std::string_view kPostTitleLimit = "post_title_limit";

// Embedding Service metrics
constexpr std::string_view kEmbedQueued = "embed_svc_queued";
constexpr std::string_view kEmbedInflight = "embed_in_flight";
constexpr std::string_view kEmbedInferActive = "embed_infer_active";
constexpr std::string_view kEmbedInferOldestMs = "embed_infer_oldest_ms";
constexpr std::string_view kEmbedInferStarted = "embed_infer_started";
constexpr std::string_view kEmbedInferCompleted = "embed_infer_completed";
constexpr std::string_view kEmbedInferLastMs = "embed_infer_last_ms";
constexpr std::string_view kEmbedInferMaxMs = "embed_infer_max_ms";
constexpr std::string_view kEmbedInferWarnCount = "embed_infer_warn_count";
constexpr std::string_view kPostEmbedLimit = "post_embed_limit";

// FTS5 indexing metrics
constexpr std::string_view kFts5Queued = "fts5_queued";
constexpr std::string_view kFts5Dropped = "fts5_dropped";
constexpr std::string_view kFts5Consumed = "fts5_consumed";

// Document counts
constexpr std::string_view kDocumentsTotal = "documents_total";
constexpr std::string_view kDocumentsIndexed = "documents_indexed"; // FTS5 indexed docs
constexpr std::string_view kDocumentsContentExtracted = "documents_content_extracted";
constexpr std::string_view kDocumentsEmbedded =
    "documents_embedded"; // Docs with has_embedding=1 status
constexpr std::string_view kVectorCount = "vector_count";

// Search metrics
constexpr std::string_view kSearchActive = "search_active";
constexpr std::string_view kSearchQueued = "search_queued";
constexpr std::string_view kSearchExecuted = "search_executed";
constexpr std::string_view kSearchCacheHitRatePct = "search_cache_hit_rate_pct";
constexpr std::string_view kSearchAvgLatencyUs = "search_avg_latency_us";
constexpr std::string_view kSearchConcurrencyLimit = "search_concurrency_limit";
constexpr std::string_view kSearchRejected = "request_search_rejected";

// Unified request admission metrics
constexpr std::string_view kListActive = "request_list_active";
constexpr std::string_view kListRejected = "request_list_rejected";
constexpr std::string_view kGrepActive = "request_grep_active";
constexpr std::string_view kGrepRejected = "request_grep_rejected";
constexpr std::string_view kAddDeferred = "request_add_deferred";
constexpr std::string_view kAddRejected = "request_add_rejected";

// Route-separated DB pool metrics (write/work vs read)
constexpr std::string_view kDbWritePoolAvailable = "db_write_pool_available";
constexpr std::string_view kDbWritePoolTotalConnections = "db_write_pool_total_connections";
constexpr std::string_view kDbWritePoolAvailableConnections = "db_write_pool_available_connections";
constexpr std::string_view kDbWritePoolActiveConnections = "db_write_pool_active_connections";
constexpr std::string_view kDbWritePoolWaitingRequests = "db_write_pool_waiting_requests";
constexpr std::string_view kDbWritePoolMaxObservedWaiting = "db_write_pool_max_observed_waiting";
constexpr std::string_view kDbWritePoolTotalWaitMicros = "db_write_pool_total_wait_micros";
constexpr std::string_view kDbWritePoolTimeoutCount = "db_write_pool_timeout_count";
constexpr std::string_view kDbWritePoolFailedAcquisitions = "db_write_pool_failed_acquisitions";
constexpr std::string_view kDbWritePoolSlowHolders = "db_write_pool_slow_holders";
constexpr std::string_view kDbWritePoolMaxHolderMicros = "db_write_pool_max_holder_us";

constexpr std::string_view kDbReadPoolAvailable = "db_read_pool_available";
constexpr std::string_view kDbReadPoolTotalConnections = "db_read_pool_total_connections";
constexpr std::string_view kDbReadPoolAvailableConnections = "db_read_pool_available_connections";
constexpr std::string_view kDbReadPoolActiveConnections = "db_read_pool_active_connections";
constexpr std::string_view kDbReadPoolWaitingRequests = "db_read_pool_waiting_requests";
constexpr std::string_view kDbReadPoolMaxObservedWaiting = "db_read_pool_max_observed_waiting";
constexpr std::string_view kDbReadPoolTotalWaitMicros = "db_read_pool_total_wait_micros";
constexpr std::string_view kDbReadPoolTimeoutCount = "db_read_pool_timeout_count";
constexpr std::string_view kDbReadPoolFailedAcquisitions = "db_read_pool_failed_acquisitions";
constexpr std::string_view kDbReadPoolSlowHolders = "db_read_pool_slow_holders";
constexpr std::string_view kDbReadPoolMaxHolderMicros = "db_read_pool_max_holder_us";

// Ingestion metrics
constexpr std::string_view kDeferredQueueDepth = "deferred_queue_depth";
constexpr std::string_view kSnapshotPersisted = "snapshot_persisted";
constexpr std::string_view kPostIngestDrained = "post_ingest_drained";
constexpr std::string_view kIndexVisible = "index_visible";

// Storage and local disk-pressure metrics
constexpr std::string_view kStorageLogicalBytes = "storage_logical_bytes";
constexpr std::string_view kStoragePhysicalBytes = "storage_physical_bytes";
constexpr std::string_view kStorageDocuments = "storage_documents";
constexpr std::string_view kStorageSavedBytes = "storage_saved_bytes";
constexpr std::string_view kStorageSavedPct = "storage_saved_pct";
constexpr std::string_view kStorageCapacityBytesLow = "storage_capacity_bytes_low";
constexpr std::string_view kStorageCapacityBytesHigh = "storage_capacity_bytes_high";
constexpr std::string_view kStorageAvailableBytesLow = "storage_available_bytes_low";
constexpr std::string_view kStorageAvailableBytesHigh = "storage_available_bytes_high";
constexpr std::string_view kStoragePressureLevel = "storage_pressure_level";
constexpr std::string_view kStorageWarningFreePercentBp = "storage_warning_free_percent_bp";
constexpr std::string_view kStorageWriteAdmissionBytesLow = "storage_write_admission_bytes_low";
constexpr std::string_view kStorageWriteAdmissionBytesHigh = "storage_write_admission_bytes_high";
constexpr std::string_view kStorageEmergencyReserveBytesLow = "storage_emergency_reserve_bytes_low";
constexpr std::string_view kStorageEmergencyReserveBytesHigh =
    "storage_emergency_reserve_bytes_high";

// Detailed storage breakdown
constexpr std::string_view kCasPhysicalBytes = "cas_physical_bytes";
constexpr std::string_view kCasUniqueRawBytes = "cas_unique_raw_bytes";
constexpr std::string_view kCasDedupSavedBytes = "cas_dedup_saved_bytes";
constexpr std::string_view kCasCompressSavedBytes = "cas_compress_saved_bytes";
constexpr std::string_view kMetadataPhysicalBytes = "metadata_physical_bytes";
constexpr std::string_view kIndexPhysicalBytes = "index_physical_bytes";
constexpr std::string_view kVectorPhysicalBytes = "vector_physical_bytes";
constexpr std::string_view kLogsTmpPhysicalBytes = "logs_tmp_physical_bytes";
constexpr std::string_view kPhysicalTotalBytes = "physical_total_bytes";
// Present (1) only until the first disk scan after startup finishes.
constexpr std::string_view kPhysicalScanPending = "physical_scan_pending";

// WAL metrics (detailed optics for the write-ahead log data system)
constexpr std::string_view kWALActiveTransactions = "wal_active_transactions";
constexpr std::string_view kWALPendingEntries = "wal_pending_entries";
constexpr std::string_view kWALTotalEntries = "wal_total_entries";
constexpr std::string_view kWALTotalBytes = "wal_total_bytes";
constexpr std::string_view kWALLogFileCount = "wal_log_file_count";

// Session metrics
constexpr std::string_view kWatchEnabled = "watch_enabled";
constexpr std::string_view kWatchIntervalMs = "watch_interval_ms";

// Tuning metrics
constexpr std::string_view kTuningPostIngestCapacity = "tuning_post_ingest_capacity";
constexpr std::string_view kTuningPostIngestThreadsMin = "tuning_post_ingest_threads_min";
constexpr std::string_view kTuningPostIngestThreadsMax = "tuning_post_ingest_threads_max";
constexpr std::string_view kTuningAdmitWarnThreshold = "tuning_admit_warn_threshold";
constexpr std::string_view kTuningAdmitStopThreshold = "tuning_admit_stop_threshold";

// WorkCoordinator metrics
constexpr std::string_view kWorkCoordinatorActive = "work_coordinator_active";
constexpr std::string_view kWorkCoordinatorRunning = "work_coordinator_running";
constexpr std::string_view kWorkCoordinatorProgressProbesPosted =
    "work_coordinator_progress_probes_posted";
constexpr std::string_view kWorkCoordinatorProgressProbesCompleted =
    "work_coordinator_progress_probes_completed";
constexpr std::string_view kWorkCoordinatorProgressProbeInFlight =
    "work_coordinator_progress_probe_in_flight";
constexpr std::string_view kWorkCoordinatorLastProgressAgeMs =
    "work_coordinator_last_progress_age_ms";

// Vector checkpoint metrics
constexpr std::string_view kVectorCheckpointPhase = "vector_checkpoint_phase";
constexpr std::string_view kVectorCheckpointRequests = "vector_checkpoint_requests";
constexpr std::string_view kVectorCheckpointCoalesced = "vector_checkpoint_coalesced";
constexpr std::string_view kVectorCheckpointStarted = "vector_checkpoint_started";
constexpr std::string_view kVectorCheckpointCompleted = "vector_checkpoint_completed";
constexpr std::string_view kVectorCheckpointTimedOut = "vector_checkpoint_timed_out";
constexpr std::string_view kVectorCheckpointPostFailures = "vector_checkpoint_post_failures";
constexpr std::string_view kVectorCheckpointQueuedAgeMs = "vector_checkpoint_queued_age_ms";
constexpr std::string_view kVectorCheckpointRunningAgeMs = "vector_checkpoint_running_age_ms";

// Other request counts
constexpr std::string_view kServiceFsmState = "service_fsm_state";
constexpr std::string_view kEmbeddingState = "embedding_state";
constexpr std::string_view kPluginHostState = "plugin_host_state";
constexpr std::string_view kPluginSkippedCount = "plugin_skipped_count";
constexpr std::string_view kContentExtractorsLoaded = "content_extractors_loaded";
constexpr std::string_view kEntityExtractorsLoaded = "entity_extractors_loaded";
constexpr std::string_view kTitleExtractorEnabled = "title_extractor_enabled";
constexpr std::string_view kPostIngestUseBus = "post_ingest_use_bus";

// Stream metrics
constexpr std::string_view kStreamTotal = "stream_total";
constexpr std::string_view kStreamBatches = "stream_batches";
constexpr std::string_view kStreamKeepalives = "stream_keepalives";
constexpr std::string_view kStreamTtfbAvgMs = "stream_ttfb_avg_ms";

// File/Directory add tracking
constexpr std::string_view kFilesAdded = "files_added";
constexpr std::string_view kDirectoriesAdded = "directories_added";
constexpr std::string_view kFilesProcessed = "files_processed";
constexpr std::string_view kDirectoriesProcessed = "directories_processed";

// Event Bus metrics
constexpr std::string_view kBusEmbedQueued = "bus_embed_queued";
constexpr std::string_view kBusEmbedConsumed = "bus_embed_consumed";
constexpr std::string_view kBusEmbedDropped = "bus_embed_dropped";
constexpr std::string_view kBusEmbedPreparedDocsQueued = "bus_embed_prepared_docs_queued";
constexpr std::string_view kBusEmbedPreparedChunksQueued = "bus_embed_prepared_chunks_queued";
constexpr std::string_view kBusEmbedHashOnlyDocsQueued = "bus_embed_hash_only_docs_queued";
constexpr std::string_view kBusPostQueued = "bus_post_queued";
constexpr std::string_view kBusPostConsumed = "bus_post_consumed";
constexpr std::string_view kBusPostDropped = "bus_post_dropped";

// Resource Governor metrics
constexpr std::string_view kPressureLevel = "pressure_level";

// Repair Service metrics
constexpr std::string_view kRepairRunning = "repair_running";
constexpr std::string_view kRepairInProgress = "repair_in_progress";
constexpr std::string_view kRepairQueueDepth = "repair_queue_depth";
constexpr std::string_view kRepairBatchesAttempted = "repair_batches_attempted";
constexpr std::string_view kRepairEmbeddingsGenerated = "repair_embeddings_generated";
constexpr std::string_view kRepairEmbeddingsSkipped = "repair_embeddings_skipped";
constexpr std::string_view kRepairFailedOperations = "repair_failed_operations";
constexpr std::string_view kRepairIdleTicks = "repair_idle_ticks";
constexpr std::string_view kRepairBusyTicks = "repair_busy_ticks";
constexpr std::string_view kRepairTotalBacklog = "repair_total_backlog";
constexpr std::string_view kRepairProcessed = "repair_processed";
constexpr std::string_view kRepairPathTreeRepaired = "repair_path_tree_repaired";
constexpr std::string_view kRepairCurrentOperationCode = "repair_current_operation_code";
constexpr std::string_view kRepairCurrentOperationElapsedMs = "repair_current_operation_elapsed_ms";

// Totals across daemon restarts (LifetimeCounters). Absent until the saved totals are loaded.
constexpr std::string_view kLifetimeRequests = "lifetime_requests";
constexpr std::string_view kLifetimeSearches = "lifetime_searches";
constexpr std::string_view kLifetimePostIngestProcessed = "lifetime_post_ingest_processed";
constexpr std::string_view kLifetimePostIngestFailed = "lifetime_post_ingest_failed";
constexpr std::string_view kLifetimeRepairBatches = "lifetime_repair_batches";
constexpr std::string_view kLifetimeRepairEmbeddings = "lifetime_repair_embeddings";
constexpr std::string_view kLifetimeDedupSavedBytes = "lifetime_dedup_saved_bytes";

// Wire codes published under kRepairCurrentOperationCode (0 = idle). The daemon and the CLI both
// read this table, so an operation is named in exactly one place.
struct RepairOperationCode {
    uint64_t code;
    std::string_view name;
};
inline constexpr std::array<RepairOperationCode, 13> kRepairOperationCodes = {{
    {1, "stuck_docs"},
    {2, "orphans"},
    {3, "mime"},
    {4, "downloads"},
    {5, "path_tree"},
    {6, "dedupe"},
    {7, "chunks"},
    {8, "block_refs"},
    {9, "graph"},
    {10, "fts5"},
    {11, "embeddings"},
    {12, "topology"},
    {13, "optimize"},
}};

constexpr uint64_t repairOperationCodeForName(std::string_view name) noexcept {
    for (const auto& entry : kRepairOperationCodes) {
        if (entry.name == name)
            return entry.code;
    }
    return 0;
}

constexpr std::string_view repairOperationNameForCode(uint64_t code) noexcept {
    for (const auto& entry : kRepairOperationCodes) {
        if (entry.code == code)
            return entry.name;
    }
    return "";
}

// Topology rebuild telemetry
constexpr std::string_view kTopologyRebuildRunning = "topology_rebuild_running";
constexpr std::string_view kTopologyDirtyDocuments = "topology_dirty_documents";
constexpr std::string_view kTopologyLastSuccessAgeMs = "topology_last_success_age_ms";
constexpr std::string_view kTopologyRebuildLagMs = "topology_rebuild_lag_ms";
constexpr std::string_view kTopologyRebuildRunningAgeMs = "topology_rebuild_running_age_ms";
constexpr std::string_view kTopologyLastDurationMs = "topology_last_duration_ms";
constexpr std::string_view kTopologyRebuildsTotal = "topology_rebuilds_total";
constexpr std::string_view kTopologyRebuildFailuresTotal = "topology_rebuild_failures_total";
constexpr std::string_view kTopologyLastDocumentsRequested = "topology_last_documents_requested";
constexpr std::string_view kTopologyLastDocumentsProcessed = "topology_last_documents_processed";
constexpr std::string_view kTopologyLastClustersBuilt = "topology_last_clusters_built";
constexpr std::string_view kTopologyLastMembershipsBuilt = "topology_last_memberships_built";
constexpr std::string_view kTopologyLastDirtySeedCount = "topology_last_dirty_seed_count";
constexpr std::string_view kTopologyLastDirtyRegionDocs = "topology_last_dirty_region_docs";
constexpr std::string_view kTopologyLastCoalescedDirtySets = "topology_last_coalesced_dirty_sets";
constexpr std::string_view kTopologyLastFallbackFullRebuilds =
    "topology_last_fallback_full_rebuilds";

} // namespace yams::daemon::metrics

namespace yams::daemon::readiness {

// Core readiness gates
constexpr std::string_view kIpcServer = "ipc_server";
constexpr std::string_view kContentStore = "content_store";
constexpr std::string_view kDatabase = "database";
constexpr std::string_view kMetadataRepo = "metadata_repo";
constexpr std::string_view kSearchEngine = "search_engine";
constexpr std::string_view kModelProvider = "model_provider";
constexpr std::string_view kVectorIndex = "vector_index";
constexpr std::string_view kVectorDb = "vector_db";
constexpr std::string_view kPlugins = "plugins";
constexpr std::string_view kRepairService = "repair_service";

// Extended readiness details
constexpr std::string_view kVectorDbInitAttempted = "vector_db_init_attempted";
constexpr std::string_view kVectorDbReady = "vector_db_ready";
constexpr std::string_view kVectorDbDim = "vector_db_dim";
// Present (and true) only when vectors are disabled by configuration, so clients can tell that
// apart from a vector database that has not finished initializing.
constexpr std::string_view kVectorDbDisabled = "vector_db_disabled";
constexpr std::string_view kSearchEngineDegraded = "search_engine_degraded";
constexpr std::string_view kEmbeddingReady = "embedding_ready";
constexpr std::string_view kEmbeddingDegraded = "embedding_degraded";
constexpr std::string_view kPluginsReady = "plugins_ready";
constexpr std::string_view kPluginsDegraded = "plugins_degraded";
constexpr std::string_view kContentExtractorsReady = "content_extractors_ready";
constexpr std::string_view kTopologyArtifactsFresh = "topology_artifacts_fresh";
constexpr std::string_view kTopologyRebuildRunning = "topology_rebuild_running";
constexpr std::string_view kVectorEmbeddingsAvailable = "vector_embeddings_available";
constexpr std::string_view kVectorScoringEnabled = "vector_scoring_enabled";
constexpr std::string_view kSearchEngineBuildReasonInitial = "search_engine_build_reason_initial";
constexpr std::string_view kSearchEngineBuildReasonRebuild = "search_engine_build_reason_rebuild";
constexpr std::string_view kSearchEngineBuildReasonDegraded = "search_engine_build_reason_degraded";

constexpr std::string_view kSearchEngineLexicalReady = "search_engine_lexical";
constexpr std::string_view kSearchEngineVectorUsable = "search_engine_vector_usable";
constexpr std::string_view kSearchEngineHybridUsable = "search_engine_hybrid_usable";
constexpr std::string_view kSearchEngineLexicalEnhancementConfigured =
    "search_engine_lexical_enhancement_configured";
constexpr std::string_view kSearchEngineLexicalEnhancementReady =
    "search_engine_lexical_enhancement_ready";
constexpr std::string_view kSearchEngineLexicalEnhancementBuilding =
    "search_engine_lexical_enhancement_building";
constexpr std::string_view kSearchEngineFragmentGeometryReady =
    "search_engine_fragment_geometry_ready";

} // namespace yams::daemon::readiness

namespace yams::daemon::dbphase {

// Database init phase values surfaced via StateComponent.readiness.databasePhase
// and the StatusResponse.databasePhase IPC field. Pin the strings here so
// daemon writers and CLI/MCP readers cannot drift.
constexpr std::string_view kOpening = "opening";
// Full metadata quick_check, run when no trusted clean-shutdown stamp exists.
// It reads every page, so on a large database it can take many minutes.
constexpr std::string_view kCheckingIntegrity = "checking_integrity";
constexpr std::string_view kRecovering = "recovering";
constexpr std::string_view kSalvaging = "salvaging";
constexpr std::string_view kMigrating = "migrating";
// A migration failed and startup stopped; lastError names the migration and the error.
constexpr std::string_view kMigrationFailed = "migration_failed";
constexpr std::string_view kReady = "ready";

} // namespace yams::daemon::dbphase

namespace yams::daemon::maintenance_phase {

constexpr std::string_view kIdle = "idle";
constexpr std::string_view kRecoveryCleanup = "recovery_cleanup";
constexpr std::string_view kSalvaging = "salvaging";
constexpr std::string_view kVacuuming = "vacuuming";

} // namespace yams::daemon::maintenance_phase

namespace yams::daemon::status_keys {

// Keys used to piggyback string/integer status fields in
// StatusResponse.request_counts (proto IPC) and the bootstrap status JSON
// written to $XDG_RUNTIME_DIR/yams-daemon.status.json.
constexpr std::string_view kDatabasePhase = "database_phase";
constexpr std::string_view kDatabasePhaseElapsedMs = "database_phase_elapsed_ms";
constexpr std::string_view kMaintenancePhase = "maintenance_phase";
constexpr std::string_view kMaintenancePhaseElapsedMs = "maintenance_phase_elapsed_ms";
constexpr std::string_view kDatabaseRecoveredAt = "database_recovered_at";
constexpr std::string_view kDatabaseRecoveredFrom = "database_recovered_from";
constexpr std::string_view kStorageWarning = "storage_warning";
constexpr std::string_view kHostPressureSource = "host_pressure_source";
constexpr std::string_view kHostPressureElevated = "host_pressure_elevated";
constexpr std::string_view kHostCpuPressurePct = "host_cpu_pressure_pct";
constexpr std::string_view kHostIoPressurePct = "host_io_pressure_pct";
constexpr std::string_view kHostMemoryPressurePct = "host_memory_pressure_pct";
constexpr std::string_view kHostLoadPerCpu = "host_load_per_cpu";
constexpr std::string_view kDeferredBackgroundWork = "deferred_background_work";
constexpr std::string_view kSupportsPathUnlink = "supports_path_unlink_v1";

} // namespace yams::daemon::status_keys

namespace yams::daemon::ir_metrics {
constexpr std::string_view kIRSchemaVersion = "topology_ablation_quality_v1";
constexpr std::string_view kIRTestKey = "test";
constexpr std::string_view kIRTestName = "topology_ablation_quality";
constexpr std::string_view kIRAxisKey = "axis";
constexpr std::string_view kIRAxisIdKey = "axis_id";
constexpr std::string_view kIRNdcgAtK = "ndcg_at_k";
constexpr std::string_view kIRMrrAtK = "mrr_at_k";
constexpr std::string_view kIRMap = "map";
constexpr std::string_view kIRRecallAtK = "recall_at_k";
constexpr std::string_view kIRRecallAt100 = "recall_at_100";
constexpr std::string_view kIRFixtureStatus = "fixture_status";
} // namespace yams::daemon::ir_metrics
