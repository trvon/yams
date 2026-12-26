#include <spdlog/spdlog.h>
#include <algorithm>
#include <cctype>
#include <charconv>
#include <chrono>
#include <ctime>
#include <fstream>
#include <iomanip>
#include <set>
#include <sstream>
#include <string>
#include <yams/common/fs_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/config/config_migration.h>
#include <yams/config/detail/config_parse_utils.h>

namespace yams::config {

namespace fs = std::filesystem;

namespace {

// Thread-safe replacement for std::localtime + std::put_time.
std::string formatLocalTime(std::time_t t, const char* format) {
    std::tm tm{};
#ifdef _WIN32
    localtime_s(&tm, &t);
#else
    localtime_r(&t, &tm);
#endif
    std::ostringstream out;
    out << std::put_time(&tm, format);
    return out.str();
}

constexpr int kLatestConfigVersion = 3;

using ConfigMap = std::map<std::string, std::map<std::string, std::string>>;

void mergeMissingValues(ConfigMap& target, const ConfigMap& source,
                        std::vector<std::string>* addedKeys = nullptr) {
    for (const auto& [section, kv] : source) {
        auto& destination = target[section];
        for (const auto& [key, value] : kv) {
            if (destination.find(key) == destination.end()) {
                destination[key] = value;
                if (addedKeys) {
                    addedKeys->push_back(section + "." + key);
                }
            }
        }
    }
}

// Keep the compatibility dimension keys aligned whenever a migration or additive
// update fills in defaults. An older install (for example a 384-d ONNX corpus) must
// not receive a 1024-d default for a missing sibling key: the mixed config emits
// dimension-conflict warnings and misreports the stored vector dimension.
// `reference` is the pre-migration config; the first present key wins, matching the
// embeddings > vector_database > vector_index precedence used by ConfigResolver.
void alignDimensionKeys(ConfigMap& merged, const ConfigMap& reference) {
    struct KeyRef {
        const char* section;
        const char* key;
    };
    static constexpr KeyRef kDimensionKeys[] = {
        {"embeddings", "embedding_dim"},
        {"vector_database", "embedding_dim"},
        {"vector_index", "dimension"},
    };

    std::string existing;
    for (const auto& ref : kDimensionKeys) {
        const auto sectionIt = reference.find(ref.section);
        if (sectionIt == reference.end()) {
            continue;
        }
        const auto keyIt = sectionIt->second.find(ref.key);
        if (keyIt != sectionIt->second.end() && !keyIt->second.empty()) {
            existing = keyIt->second;
            break;
        }
    }
    if (existing.empty()) {
        return;
    }
    for (const auto& ref : kDimensionKeys) {
        merged[ref.section][ref.key] = existing;
    }
}
} // namespace

Result<bool> ConfigMigrator::needsMigration(const fs::path& configPath) {
    if (!fs::exists(configPath)) {
        // No config exists, do not migrate (fresh install should show welcome/init)
        return false;
    }

    auto versionResult = getConfigVersion(configPath);
    if (!versionResult) {
        // Can't determine version, assume v1 -> needs migration
        return true;
    }

    // Check if current version is less than latest supported schema
    return versionResult.value().major < kLatestConfigVersion;
}

Result<ConfigVersion> ConfigMigrator::getConfigVersion(const fs::path& configPath) {
    if (!fs::exists(configPath)) {
        return Error{ErrorCode::FileNotFound, "Config file not found"};
    }

    auto configResult = parseTomlConfig(configPath);
    if (!configResult) {
        return Error{configResult.error()};
    }

    const auto& config = configResult.value();

    // Look for version section
    if (const auto secIt = config.find("version"); secIt != config.end()) {
        const auto& version = secIt->second;
        if (const auto verIt = version.find("config_version"); verIt != version.end()) {
            const auto parsed = detail::parseSignedIntegral<int>(verIt->second);
            if (!parsed || *parsed < 1) {
                return Error{ErrorCode::InvalidData,
                             "Invalid config_version value: " + verIt->second};
            }
            ConfigVersion v;
            v.major = *parsed;
            return v;
        }
    }

    // No version section, assume v1
    ConfigVersion v1;
    v1.major = 1;
    v1.minor = 0;
    v1.patch = 0;
    return v1;
}

Result<void> ConfigMigrator::migrateToLatest(const fs::path& configPath, bool createBackup) {
    spdlog::info("Starting config migration to v{}", kLatestConfigVersion);

    int sourceVersion = 1;
    if (fs::exists(configPath)) {
        auto versionResult = getConfigVersion(configPath);
        if (versionResult) {
            sourceVersion = versionResult.value().major;
            if (sourceVersion >= kLatestConfigVersion) {
                spdlog::info("Configuration already at latest version {}", sourceVersion);
                return Result<void>();
            }
        }
    }

    // Create backup if requested
    fs::path backupPath;
    if (createBackup && fs::exists(configPath)) {
        auto backupResult = this->createBackup(configPath);
        if (!backupResult) {
            return Error{backupResult.error()};
        }
        backupPath = backupResult.value();
        spdlog::info("Created backup at: {}", backupPath.string());
    }

    // Parse existing config if it exists
    std::map<std::string, std::map<std::string, std::string>> oldConfig;
    if (fs::exists(configPath)) {
        auto parseResult = parseTomlConfig(configPath);
        if (!parseResult) {
            return Error{parseResult.error()};
        }
        oldConfig = parseResult.value();
    }

    std::map<std::string, std::map<std::string, std::string>> mergedConfig;
    if (sourceVersion <= 1) {
        // v1 -> latest: apply legacy key mappings onto latest defaults.
        auto latestDefaults = getLatestConfigDefaults();
        mergedConfig = mergeConfigs(oldConfig, latestDefaults);
    } else {
        // v2 -> latest: keep user values and fill missing latest defaults.
        mergedConfig = oldConfig;
        mergeMissingValues(mergedConfig, getLatestConfigDefaults());
        mergeMissingValues(mergedConfig, getLatestAdditiveDefaults());
    }

    // Preserve an existing install's embedding dimension when defaults fill in a
    // missing sibling key, so the migrated config cannot disagree with its vectors.
    alignDimensionKeys(mergedConfig, oldConfig);

    // Update version metadata to latest
    auto now = std::chrono::system_clock::now();
    auto t = std::chrono::system_clock::to_time_t(now);
    std::stringstream ss;
    ss << formatLocalTime(t, "%Y-%m-%d");
    mergedConfig["version"]["config_version"] = std::to_string(kLatestConfigVersion);
    mergedConfig["version"]["migration_date"] = ss.str();
    mergedConfig["version"]["migrated_from"] = std::to_string(sourceVersion);

    // Write new config
    ConfigVersion latest;
    latest.major = kLatestConfigVersion;
    latest.minor = 0;
    latest.patch = 0;

    auto writeResult = writeTomlConfig(configPath, mergedConfig, latest);
    if (!writeResult) {
        // Restore backup if write failed
        std::error_code existsEc;
        if (!backupPath.empty() && fs::exists(backupPath, existsEc) && !existsEc) {
            std::error_code copyEc;
            fs::copy(backupPath, configPath, fs::copy_options::overwrite_existing, copyEc);
            if (copyEc) {
                spdlog::error("Migration failed and backup restore also failed: {}",
                              copyEc.message());
            } else {
                spdlog::error("Migration failed, restored backup");
            }
        }
        return writeResult;
    }

    spdlog::info("Successfully migrated config to v{}", kLatestConfigVersion);
    logMigration("migrate", "Successfully migrated from v" + std::to_string(sourceVersion) +
                                " to v" + std::to_string(kLatestConfigVersion));

    return Result<void>();
}

Result<void> ConfigMigrator::createDefaultLatestConfig(const fs::path& configPath) {
    spdlog::info("Creating default v{} config at: {}", kLatestConfigVersion, configPath.string());

    // Ensure parent directory exists
    yams::common::ensureDirectories(configPath.parent_path());

    // Get latest defaults
    auto latestDefaults = getLatestConfigDefaults();

    // Write config
    ConfigVersion latest;
    latest.major = kLatestConfigVersion;
    latest.minor = 0;
    latest.patch = 0;

    return writeTomlConfig(configPath, latestDefaults, latest);
}

std::map<std::string, std::map<std::string, std::string>>
ConfigMigrator::getLatestAdditiveDefaults() {
    // No post-v3 additive keys yet; keep this hook for future additive migrations.
    return {};
}

std::vector<MigrationEntry> ConfigMigrator::getV1ToLatestMigrationMap() {
    return {
        // Core mappings
        {"core.data_dir", "core.data_dir", "~/.yams/data", "Data storage directory", true},
        {"core.storage_engine", "storage.engine", "local", "Storage engine type", true},

        // Auth mappings (direct copy)
        {"auth.private_key_path", "auth.private_key_path", "", "Private key path", false},
        {"auth.public_key_path", "auth.public_key_path", "", "Public key path", false},
        {"auth.api_keys", "auth.api_keys", "", "API keys", false},

        // Compression mappings
        {"compression.enable", "compression.enable", "true", "Enable compression", false},
        {"compression.algorithm", "compression.algorithm", "zstd", "Compression algorithm", false},
        {"compression.zstd_level", "compression.zstd_level", "9", "ZSTD compression level", false},
        {"compression.lzma_level", "compression.lzma_level", "6", "LZMA compression level", false},
        {"compression.chunk_threshold", "compression.chunk_threshold", "1024",
         "Min size to compress", false},
        {"compression.always_compress_above", "compression.always_compress_above", "10485760",
         "Always compress above", false},
        {"compression.never_compress_below", "compression.never_compress_below", "1024",
         "Never compress below", false},
        {"compression.compress_after_days", "compression.compress_after_days", "1",
         "Days before compression", false},
        {"compression.archive_after_days", "compression.archive_after_days", "30",
         "Days before archiving", false},
        {"compression.max_concurrent_compressions", "compression.max_concurrent_compressions", "4",
         "Max parallel compressions", false},
        {"compression.async_compression", "compression.async_compression", "true",
         "Async compression", false},

        // Search.hybrid mappings
        {"search.hybrid.enable_kg", "search.hybrid.enable_kg", "true", "Enable knowledge graph",
         false},
        {"search.hybrid.vector_weight", "search.hybrid.vector_weight", "0.6",
         "Vector search weight", false},
        {"search.hybrid.keyword_weight", "search.hybrid.keyword_weight", "0.35",
         "Keyword search weight", false},
        {"search.hybrid.kg_entity_weight", "search.hybrid.kg_entity_weight", "0.03",
         "KG entity weight", false},
        {"search.hybrid.structural_weight", "search.hybrid.structural_weight", "0.02",
         "Structural weight", false},
        {"search.hybrid.kg_max_neighbors", "search.hybrid.kg_max_neighbors", "32",
         "Max KG neighbors", false},
        {"search.hybrid.kg_max_hops", "search.hybrid.kg_max_hops", "1", "Max KG hops", false},
        {"search.hybrid.kg_budget_ms", "search.hybrid.kg_budget_ms", "20", "KG time budget", false},
        {"search.hybrid.generate_explanations", "search.hybrid.generate_explanations", "true",
         "Generate explanations", false},

        // Knowledge graph mappings
        {"knowledge_graph.db_path", "knowledge_graph.db_path", "", "KG database path", false},
        {"knowledge_graph.enable_alias_fts", "knowledge_graph.enable_alias_fts", "true",
         "Enable FTS", false},
        {"knowledge_graph.enable_wal", "knowledge_graph.enable_wal", "true", "Enable WAL", false},
        {"knowledge_graph.node_cache_capacity", "knowledge_graph.node_cache_capacity", "10000",
         "Node cache size", false},
        {"knowledge_graph.alias_cache_capacity", "knowledge_graph.alias_cache_capacity", "50000",
         "Alias cache size", false},
        {"knowledge_graph.embedding_cache_capacity", "knowledge_graph.embedding_cache_capacity",
         "10000", "Embedding cache size", false},
        {"knowledge_graph.neighbor_cache_capacity", "knowledge_graph.neighbor_cache_capacity",
         "10000", "Neighbor cache size", false},
    };
}

std::map<std::string, std::map<std::string, std::string>>
ConfigMigrator::getLatestConfigDefaults() {
    auto now = std::chrono::system_clock::now();
    auto time_t = std::chrono::system_clock::to_time_t(now);
    std::stringstream ss;
    ss << formatLocalTime(time_t, "%Y-%m-%d");

    return {{"version",
             {{"config_version", std::to_string(kLatestConfigVersion)},
              {"migrated_from", "0"},
              {"migration_date", ss.str()}}},

            {"core",
             {{"data_dir", "~/.yams/data"},
              {"enable_wal", "true"},
              {"enable_telemetry", "false"},
              {"log_level", "info"}}},

            {"auth",
             {
                 // Auth settings are copied from existing config
             }},

            {"performance",
             {{"num_worker_threads", "4"},
              {"io_thread_pool_size", "2"},
              {"max_concurrent_operations", "100"},
              {"enable_memory_mapping", "false"},
              {"cache_size_mb", "512"}}},

            {"storage",
             {{"engine", "local"},
              {"base_path", "~/.yams/data"},
              {"enable_compression", "true"},
              {"enable_deduplication", "true"},
              {"enable_chunking", "true"},
              {"objects_dir", "objects"},
              {"staging_dir", "staging"}}},

            {"storage.s3",
             {{"url", ""},
              {"region", "us-east-1"},
              {"endpoint", ""},
              {"access_key", ""},
              {"secret_key", ""},
              {"session_token", ""},
              {"use_path_style", "false"},
              {"fallback_policy", "strict"},
              {"fallback_local_data_dir", ""}}},

            {"storage.s3.r2",
             {{"auth_mode", "direct"},
              {"api_token", ""},
              {"account_id", ""},
              {"parent_access_key_id", ""},
              {"permission", "object-read-write"},
              {"ttl_seconds", "3600"}}},

            {"chunking",
             {{"window_size", "48"},
              {"min_chunk_size", "1024"},
              {"max_chunk_size", "16384"},
              {"average_chunk_size", "8192"},
              {"hash_algorithm", "sha256"}}},

            {"compression",
             {{"enable", "true"},
              {"algorithm", "zstd"},
              {"zstd_level", "9"},
              {"lzma_level", "6"},
              {"chunk_threshold", "1024"},
              {"always_compress_above", "10485760"},
              {"never_compress_below", "1024"},
              {"compress_after_days", "1"},
              {"archive_after_days", "30"},
              {"max_concurrent_compressions", "4"},
              {"async_compression", "true"},
              {"decompression_cache_size", "100"},
              {"decompression_cache_size_bytes", "536870912"}}},

            {"wal",
             {{"enable", "true"},
              {"wal_directory", "wal"},
              {"max_log_size", "104857600"},
              {"sync_interval", "1000"},
              {"sync_timeout_ms", "100"},
              {"max_open_files", "10"},
              {"enable_group_commit", "true"}}},

            {"vector_database",
             {{"enable", "true"},
              {"database_path", "vectors.db"},
              {"table_name", "document_embeddings"},
              {"embedding_dim", "1024"},
              {"enable_checkpoints", "true"},
              {"checkpoint_frequency", "1000"},
              {"max_batch_size", "1000"},
              {"default_similarity_threshold", "0.35"},
              {"use_in_memory", "false"},
              {"auto_create", "true"},
              {"auto_repair", "true"}}},

            {"embeddings",
             {{"enable", "true"},
              {"backend", "simeon"},
              {"preferred_model", "simeon-default"},
              {"tokenizer_path", "models/tokenizer.json"},
              {"max_sequence_length", "512"},
              {"embedding_dim", "1024"},
              {"normalize_embeddings", "true"},
              {"enable_gpu", "false"},
              {"num_threads", "-1"},
              {"track_content_hash", "true"},
              {"model_version", "1.0.0"},
              {"embedding_schema_version", "1"},
              {"keep_model_hot", "true"},
              {"model_idle_timeout", "300"},
              {"preload_on_startup", "false"},
              {"max_model_memory_mb", "1024"}}},

            {"embeddings.selection",
             {{"mode", "budgeted"},
              {"strategy", "ranked"},
              {"max_chunks_per_doc", "8"},
              {"max_chars_per_doc", "24000"},
              {"heading_boost", "1.25"},
              {"intro_boost", "0.75"}}},

            {"embeddings.cache",
             {{"enable_query_cache", "true"},
              {"cache_size", "1000"},
              {"cache_ttl_seconds", "3600"},
              {"lru_eviction", "true"}}},

            {"vector_index",
             {{"type", "HNSW"},
              {"dimension", "1024"},
              {"distance_metric", "COSINE"},
              {"hnsw_m", "16"},
              {"hnsw_ef_construction", "200"},
              {"hnsw_ef_search", "50"},
              {"normalize_vectors", "true"},
              {"max_elements", "1000000"},
              {"enable_persistence", "true"},
              {"index_path", "vector_index.bin"},
              {"batch_size", "1000"},
              {"use_simd", "true"},
              {"num_threads", "0"},
              {"enable_delta_index", "true"},
              {"delta_threshold", "1000"}}},

            {"search",
             {{"default_limit", "10"},
              {"max_limit", "100"},
              {"enable_cache", "true"},
              {"cache_size", "1000"},
              {"cache_ttl_minutes", "60"},
              {"reranker_model", ""}}},

            {"search.path_tree", {{"enable", "false"}, {"mode", "fallback"}}},

            {"search.topology",
             {{"mode", "hybrid_assist"},
              {"vector_policy", "shadow"},
              {"min_clusters", "1"},
              {"max_clusters", "2"},
              {"max_seed_documents", "32"},
              {"representative_limit", "0"},
              {"adaptive_probe_score_gap", "0.0"},
              {"narrow_min_boundary_margin", "0.20"},
              {"max_docs", "64"},
              {"expansion_output_limit", "0"},
              {"graph_weighted_seed_ranking", "false"},
              {"medoid_boost", "0.05"},
              {"evidence_weight", "0.02"},
              {"route_scoring", "current"},
              {"sparse_dense_alpha", "0.5"},
              {"min_route_score", "0.0"}}},

            {"topology.features",
             {{"entity_fusion", "false"},
              {"entity_signature_k", "16"},
              {"entity_fusion_alpha", "0.25"},
              {"entity_min_confidence", "0.45"},
              {"matryoshka_coarse_view", "false"},
              {"matryoshka_target_dim", "1024"},
              {"minhash_sketch", "false"},
              {"minhash_sketch_dim", "16"},
              {"minhash_alpha", "0.10"}}},

            {"indexing", {{"sync_threshold", "10"}}},

            // Daemon service defaults: enable model provider + plugin autoload by default
            {"daemon",
             {{"enable", "true"},
              {"auto_start", "true"},
              {"auto_load_plugins", "true"},
              {"auto_repair", "true"},
#ifdef __APPLE__
              {"plugin_dir", "/opt/homebrew/lib/yams/plugins"}, // macOS Homebrew install location
#else
              {"plugin_dir", "/usr/local/lib/yams/plugins"}, // System install location
#endif
              {"plugin_name_policy", "relaxed"},
              {"plugin_dir_strict", "false"},
              {"use_legacy_tuner", "false"},
              {"auto_repair_batch_size", "16"},
              {"auto_rebuild_on_dim_mismatch", "false"},
              // Empty = the per-user defaults ($XDG_RUNTIME_DIR/yams-daemon.sock and its
              // PID file). A fixed /tmp path here was shared by every user on the host, so
              // two users' daemons (e.g. the packaged systemd user unit) fought for it.
              {"socket_path", ""},
              {"pid_file", ""},
              {"worker_threads", "0"},
              {"max_memory_gb", "0"},
              {"connect_timeout_ms", "1000"},
              {"request_timeout_ms", "5000"},
              {"log_level", "info"}}},

            {"daemon.instrumentation", {{"profile", "auto"}, {"msl_stack_log_warn_mb", "2048"}}},

            {"tuning",
             {{"profile", "balanced"},
              {"backpressure_read_pause_ms", "10"},
              {"worker_poll_ms", "150"},
              {"idle_cpu_pct", "10.0"},
              {"idle_mux_low_bytes", "4194304"},
              {"idle_shrink_hold_ms", "5000"},
              {"pool_scale_step", "1"},
              {"pool_ipc_min", "1"},
              {"pool_ipc_max", "32"},
              {"pool_io_min", "1"},
              {"pool_io_max", "32"},
              {"io_conn_per_thread", "8"},
              {"post_ingest_threads", "0"},
              {"post_ingest_queue_max", "1000"},
              {"list_inflight_limit", "8"},
              {"list_admission_wait_ms", "200"},
              {"grep_inflight_limit", "1"},
              {"grep_admission_wait_ms", "20000"},
              {"pool_cooldown_ms", "500"}}},

            {"search.hybrid",
             {{"enable", "true"},
              {"enable_kg", "true"},
              {"vector_weight", "0.50"},
              {"keyword_weight", "0.30"},
              {"kg_entity_weight", "0.10"},
              {"structural_weight", "0.05"},
              {"classification_weight", "0.05"},
              {"vector_top_k", "50"},
              {"keyword_top_k", "50"},
              {"final_top_k", "10"},
              {"fusion_strategy", "LINEAR_COMBINATION"},
              {"rrf_k", "60.0"},
              {"enable_reranking", "true"},
              {"rerank_top_k", "20"},
              {"rerank_threshold", "0.0"},
              {"enable_query_expansion", "false"},
              {"expansion_terms", "5"},
              {"expansion_weight", "0.3"},
              {"kg_max_neighbors", "32"},
              {"kg_max_hops", "1"},
              {"kg_budget_ms", "20"},
              {"normalize_scores", "true"},
              {"generate_explanations", "true"},
              {"include_debug_scores", "false"},
              {"parallel_search", "true"}}},

            {"knowledge_graph",
             {{"db_path", "yams.db"},
              {"enable_alias_fts", "true"},
              {"enable_wal", "true"},
              {"prefer_exact_alias_first", "true"},
              {"default_limit", "1000"},
              {"node_cache_capacity", "10000"},
              {"alias_cache_capacity", "50000"},
              {"embedding_cache_capacity", "10000"},
              {"neighbor_cache_capacity", "10000"}}},

            {"file_detection",
             {{"use_lib_magic", "true"},
              {"use_builtin_patterns", "true"},
              {"use_custom_patterns", "true"},
              {"patterns_file", ""},
              {"max_bytes_to_read", "512"},
              {"cache_results", "true"},
              {"cache_size", "1000"}}},

            {"mcp_server",
             {{"enable", "false"},
              {"transport", "stdio"},
              {"host", "localhost"},
              {"port", "8080"},
              {"path", "/mcp"},
              {"use_ssl", "false"},
              {"connect_timeout_ms", "5000"},
              {"receive_timeout_ms", "30000"},
              {"max_message_size", "1048576"},
              {"enable_ping_pong", "true"},
              {"ping_interval_s", "30"}}},

            {"experimental", {{"enable", "false"}}},

            {"daemon.models",
             {{"max_loaded_models", "4"},
              {"hot_pool_size", "2"},
              {"preload_models", "[]"},
              {"lazy_loading", "false"},
              {"model_idle_timeout_s", "300"},
              {"enable_gpu", "false"},
              {"num_threads", "4"},
              {"eviction_policy", "lru"}}},

            {"daemon.resource_pool",
             {{"min_sessions", "1"},
              {"max_sessions", "3"},
              {"idle_timeout_s", "300"},
              {"validate_on_acquire", "true"}}},

            {"daemon.graph_prune",
             {{"enabled", "false"},
              {"keep_latest", "3"},
              {"interval_minutes", "60"},
              {"initial_delay_minutes", "10"}}},

            {"cli.streaming",
             {{"enable", "true"},
              {"payload_threshold_bytes", "262144"},
              {"ttfb_threshold_ms", "150"},
              {"chunk_size_bytes", "65536"},
              {"max_inflight_chunks", "4"}}},

            {"cli.pool",
             {{"max_clients", "8"},
              {"min_clients", "1"},
              {"acquire_timeout_ms", "5000"},
              {"max_waiters", "0"},
              {"fair_queue", "true"},
              {"health_check_interval_ms", "30000"},
              {"health_check_timeout_ms", "500"},
              {"reconnect_backoff_base_ms", "100"},
              {"reconnect_backoff_max_ms", "5000"},
              {"reconnect_backoff_jitter_pct", "0.2"}}},

            {"daemon.document_retention",
             {{"enabled", "false"},
              {"keep_latest", "3"},
              {"interval_minutes", "1440"},
              {"initial_delay_minutes", "10"}}},

            {"repair",
             {{"enable_online_repair", "false"},
              {"max_repair_concurrency", "1"},
              {"repair_backoff_ms", "250"},
              {"max_retries", "3"}}},

            {"migrations",
             {{"auto_migrate", "true"},
              {"backup_before_migrate", "true"},
              {"migration_log_path", "migrations.log"}}},

            {"classification",
             {{"enable", "false"},
              {"model_path", "~/.yams/models/bart-large-mnli"},
              {"confidence_threshold", "0.7"},
              {"max_tags_per_document", "5"},
              {"max_sequence_length", "1024"},
              {"enable_batch_processing", "true"},
              {"batch_size", "16"},
              {"inference_timeout_ms", "5000"},
              {"auto_classify_on_index", "true"},
              {"enable_search_time_classification", "false"}}},

            {"downloader",
             {{"default_concurrency", "4"},
              {"default_chunk_size_bytes", "8388608"},
              {"default_timeout_ms", "60000"},
              {"follow_redirects", "true"},
              {"resume", "true"},
              {"rate_limit_global_bps", "0"},
              {"rate_limit_per_conn_bps", "0"},
              {"max_retry_attempts", "5"},
              {"retry_backoff_ms", "500"},
              {"retry_backoff_multiplier", "2.0"},
              {"retry_max_backoff_ms", "15000"},
              {"checksum_algo", "sha256"},
              {"temp_extension", ".part"},
              {"store_only", "true"},
              {"max_file_bytes", "0"}}},
            {"downloader.tls", {{"verify", "true"}, {"ca_path", ""}}},
            {"downloader.proxy", {{"url", ""}}}};
}

Result<std::map<std::string, std::map<std::string, std::string>>>
ConfigMigrator::parseTomlConfig(const fs::path& path) {
    std::map<std::string, std::map<std::string, std::string>> config;
    std::ifstream file(path);
    if (!file) {
        return Error{ErrorCode::FileNotFound, "Cannot open config file: " + path.string()};
    }

    const auto stripInlineComment = [](std::string_view text) -> std::string {
        bool inSingle = false;
        bool inDouble = false;
        bool escape = false;
        for (std::size_t i = 0; i < text.size(); ++i) {
            const char c = text[i];
            if (escape) {
                escape = false;
                continue;
            }
            if (inDouble && c == '\\') {
                escape = true;
                continue;
            }
            if (!inSingle && c == '"') {
                inDouble = !inDouble;
            } else if (!inDouble && c == '\'') {
                inSingle = !inSingle;
            } else if (!inSingle && !inDouble && c == '#') {
                return std::string(text.substr(0, i));
            }
        }
        return std::string(text);
    };
    const auto trim = [](std::string_view text) -> std::string {
        while (!text.empty() && std::isspace(static_cast<unsigned char>(text.front()))) {
            text.remove_prefix(1);
        }
        while (!text.empty() && std::isspace(static_cast<unsigned char>(text.back()))) {
            text.remove_suffix(1);
        }
        return std::string(text);
    };
    const auto bracketDelta = [](std::string_view text) -> int {
        int delta = 0;
        bool inSingle = false;
        bool inDouble = false;
        bool escape = false;
        for (std::size_t i = 0; i < text.size(); ++i) {
            const char c = text[i];
            if (escape) {
                escape = false;
                continue;
            }
            if (inDouble && c == '\\') {
                escape = true;
                continue;
            }
            if (!inSingle && c == '"') {
                inDouble = !inDouble;
            } else if (!inDouble && c == '\'') {
                inSingle = !inSingle;
            } else if (!inSingle && !inDouble) {
                if (c == '[') {
                    ++delta;
                } else if (c == ']') {
                    --delta;
                }
            }
        }
        return delta;
    };

    std::string line;
    std::string currentSection;

    while (std::getline(file, line)) {
        line = trim(stripInlineComment(line));
        if (line.empty()) {
            continue;
        }

        // Check for section headers
        if (line[0] == '[') {
            size_t end = line.find(']');
            if (end != std::string::npos) {
                currentSection = trim(std::string_view(line).substr(1, end - 1));
                config[currentSection];
            }
            continue;
        }

        // Parse key-value pairs
        size_t eq = line.find('=');
        if (eq != std::string::npos) {
            std::string key = trim(std::string_view(line).substr(0, eq));
            std::string value = trim(std::string_view(line).substr(eq + 1));

            // Accumulate multiline arrays until their closing bracket at quote depth zero.
            if (!value.empty() && value[0] == '[') {
                int depth = bracketDelta(value);
                while (depth > 0 && std::getline(file, line)) {
                    const auto piece = trim(stripInlineComment(line));
                    if (piece.empty()) {
                        continue;
                    }
                    value.push_back(' ');
                    value += piece;
                    depth += bracketDelta(piece);
                }
            }

            // Remove quotes if present
            if (value.size() >= 2 && value[0] == '"' && value.back() == '"') {
                value = value.substr(1, value.size() - 2);
            }

            config[currentSection][key] = value;
        }
    }

    return config;
}

Result<void> ConfigMigrator::writeTomlConfig(
    const fs::path& path, const std::map<std::string, std::map<std::string, std::string>>& config,
    const ConfigVersion& version) {
    std::ostringstream out;

    // Write header
    out << "# YAMS v" << version.toString() << " Configuration\n";
    out << "# Generated on: ";
    const auto now = std::chrono::system_clock::now();
    const auto time_t = std::chrono::system_clock::to_time_t(now);
    out << formatLocalTime(time_t, "%Y-%m-%d %H:%M:%S") << "\n\n";

    auto writeSection = [&](const std::string& section,
                            const std::map<std::string, std::string>& kv) {
        out << "[" << section << "]\n";
        for (const auto& [key, value] : kv) {
            if (value.empty()) {
                out << "# " << key << " = \"\"\n";
            } else if (value[0] == '[' || value == "true" || value == "false" ||
                       detail::parseSignedIntegral<std::int64_t>(value).has_value() ||
                       detail::parseDouble(value).has_value()) {
                out << key << " = " << value << "\n";
            } else {
                out << key << " = \"" << value << "\"\n";
            }
        }
        out << "\n";
    };

    // Write sections in a logical order
    const std::vector<std::string> sectionOrder = {"version",
                                                   "core",
                                                   "auth",
                                                   "performance",
                                                   "storage",
                                                   "storage.s3",
                                                   "chunking",
                                                   "compression",
                                                   "wal",
                                                   "vector_database",
                                                   "embeddings",
                                                   "embeddings.selection",
                                                   "embeddings.cache",
                                                   "vector_index",
                                                   "search",
                                                   "search.path_tree",
                                                   "search.hybrid",
                                                   "search.topology",
                                                   "indexing",
                                                   "knowledge_graph",
                                                   "file_detection",
                                                   "downloader",
                                                   "downloader.tls",
                                                   "downloader.proxy",
                                                   "mcp_server",
                                                   "daemon",
                                                   "daemon.instrumentation",
                                                   "daemon.models",
                                                   "daemon.resource_pool",
                                                   "daemon.graph_prune",
                                                   "cli.streaming",
                                                   "cli.pool",
                                                   "experimental",
                                                   "classification",
                                                   "repair",
                                                   "migrations"};

    std::set<std::string> written;
    for (const auto& section : sectionOrder) {
        if (const auto it = config.find(section); it != config.end()) {
            writeSection(section, it->second);
            written.insert(section);
        }
    }

    // Append any remaining sections not covered by the canonical order (e.g., cli.*)
    for (const auto& [section, kv] : config) {
        if (written.contains(section)) {
            continue;
        }
        writeSection(section, kv);
    }

    const std::string rendered = out.str();
    yams::common::AtomicWriteOptions opts;
    opts.restrictiveMode = true;
    opts.preservePermissions = true;
    opts.fsyncFile = true;
    auto writeRes = yams::common::atomicWriteFile(path, std::string_view(rendered), opts);
    invalidate_toml_cache(path);
    if (!writeRes) {
        return Error{ErrorCode::WriteError, "Cannot write to config file: " + path.string() + " (" +
                                                writeRes.error().message + ")"};
    }

    return Result<void>();
}

Result<fs::path> ConfigMigrator::createBackup(const fs::path& configPath) {
    auto now = std::chrono::system_clock::now();
    auto time_t = std::chrono::system_clock::to_time_t(now);

    std::stringstream ss;
    ss << configPath.stem().string() << ".backup.";
    ss << formatLocalTime(time_t, "%Y%m%d_%H%M%S");
    ss << configPath.extension().string();

    fs::path backupPath = configPath.parent_path() / ss.str();

    try {
        fs::copy(configPath, backupPath);
        return backupPath;
    } catch (const std::exception& e) {
        return Error{ErrorCode::WriteError, "Failed to create backup: " + std::string(e.what())};
    }
}

std::map<std::string, std::map<std::string, std::string>> ConfigMigrator::mergeConfigs(
    const std::map<std::string, std::map<std::string, std::string>>& oldConfig,
    const std::map<std::string, std::map<std::string, std::string>>& newDefaults) {
    auto merged = newDefaults;
    auto migrationMap = getV1ToLatestMigrationMap();

    // Apply migration mappings
    for (const auto& entry : migrationMap) {
        // Parse old key into section and key
        size_t dot = entry.old_key.find('.');
        if (dot != std::string::npos) {
            std::string oldSection = entry.old_key.substr(0, dot);
            std::string oldKey = entry.old_key.substr(dot + 1);

            // Check if old config has this value
            if (oldConfig.find(oldSection) != oldConfig.end()) {
                const auto& section = oldConfig.at(oldSection);
                if (section.find(oldKey) != section.end()) {
                    // Parse new key
                    dot = entry.new_key.find('.');
                    if (dot != std::string::npos) {
                        std::string newSection = entry.new_key.substr(0, dot);
                        std::string newKey = entry.new_key.substr(dot + 1);

                        // Copy value to new location
                        merged[newSection][newKey] = section.at(oldKey);
                        logMigration("migrate_key", entry.old_key + " -> " + entry.new_key + " = " +
                                                        section.at(oldKey));
                    }
                }
            }
        }
    }

    // Special handling for data_dir to set storage.base_path
    if (merged["core"].find("data_dir") != merged["core"].end()) {
        merged["storage"]["base_path"] = merged["core"]["data_dir"];
    }

    // Special handling for knowledge_graph.db_path - use relative path
    if (merged["knowledge_graph"]["db_path"].empty()) {
        merged["knowledge_graph"]["db_path"] = "yams.db";
    }

    return merged;
}

void ConfigMigrator::logMigration(const std::string& action, const std::string& details) {
    spdlog::debug("[CONFIG_MIGRATION] {}: {}", action, details);
}

Result<std::vector<std::string>>
ConfigMigrator::validateLatestConfigReport(const fs::path& configPath) {
    auto parseResult = parseTomlConfig(configPath);
    if (!parseResult) {
        return Error{parseResult.error()};
    }

    const auto& config = parseResult.value();
    std::vector<std::string> errors;

    // Check for required sections
    const std::vector<std::string> requiredSections = {"version", "core", "storage"};
    for (const auto& section : requiredSections) {
        if (config.find(section) == config.end()) {
            errors.push_back("Missing required section: " + section);
        }
    }

    if (auto coreIt = config.find("core"); coreIt != config.end()) {
        auto dirIt = coreIt->second.find("data_dir");
        if (dirIt == coreIt->second.end() || detail::trimView(dirIt->second).empty()) {
            errors.push_back("Missing required field: core.data_dir");
        }
    }

    // Check version
    if (auto verIt = config.find("version"); verIt != config.end()) {
        const auto& version = verIt->second;
        auto cvIt = version.find("config_version");
        if (cvIt == version.end() || cvIt->second != std::to_string(kLatestConfigVersion)) {
            errors.push_back("Invalid config version");
        }
    }

    // Validate strict integer ranges (no trailing garbage).
    auto validateRange = [](std::string_view raw, int min, int max) -> bool {
        const auto parsed = detail::parseSignedIntegral<int>(raw);
        return parsed.has_value() && *parsed >= min && *parsed <= max;
    };

    // Check compression settings
    if (auto compIt = config.find("compression"); compIt != config.end()) {
        const auto& comp = compIt->second;
        if (auto it = comp.find("zstd_level"); it != comp.end()) {
            if (!validateRange(it->second, 1, 22)) {
                errors.push_back("Invalid zstd_level (must be 1-22)");
            }
        }
        if (auto it = comp.find("lzma_level"); it != comp.end()) {
            if (!validateRange(it->second, 0, 9)) {
                errors.push_back("Invalid lzma_level (must be 0-9)");
            }
        }
        if (auto it = comp.find("algorithm"); it != comp.end()) {
            if (it->second != "zstd" && it->second != "lzma") {
                errors.push_back("compression.algorithm must be 'zstd' or 'lzma'");
            }
        }
        for (const char* boolKey : {"enable", "async_compression"}) {
            if (auto it = comp.find(boolKey); it != comp.end()) {
                if (it->second != "true" && it->second != "false") {
                    errors.push_back(std::string("compression.") + boolKey +
                                     " must be 'true' or 'false'");
                }
            }
        }
    }

    // Check daemon instrumentation profile and warning threshold.
    if (auto instrIt = config.find("daemon.instrumentation"); instrIt != config.end()) {
        const auto& instr = instrIt->second;
        if (auto it = instr.find("profile"); it != instr.end()) {
            std::string profile = it->second;
            std::transform(profile.begin(), profile.end(), profile.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
            const std::set<std::string> allowedProfiles = {
                "auto", "memory", "msl", "normal", "off", "memory_instrumentation"};
            if (allowedProfiles.find(profile) == allowedProfiles.end()) {
                errors.push_back("Invalid daemon.instrumentation.profile "
                                 "(must be auto, memory, msl, normal, or off)");
            }
        }
        if (auto it = instr.find("msl_stack_log_warn_mb"); it != instr.end()) {
            if (!validateRange(it->second, 0, 1048576)) {
                errors.push_back("Invalid daemon.instrumentation.msl_stack_log_warn_mb");
            }
        }
    }

    return errors;
}

Result<void> ConfigMigrator::validateLatestConfig(const fs::path& configPath) {
    auto report = validateLatestConfigReport(configPath);
    if (!report) {
        return report.error();
    }
    if (!report.value().empty()) {
        return Error{ErrorCode::InvalidData, report.value().front()};
    }
    return Result<void>();
}

Result<std::vector<std::string>>
ConfigMigrator::updateLatestSchemaAdditive(const fs::path& configPath, bool makeBackup,
                                           bool dryRun) {
    if (!fs::exists(configPath)) {
        return Error{ErrorCode::FileNotFound, "Config file not found: " + configPath.string()};
    }

    auto parseResult = parseTomlConfig(configPath);
    if (!parseResult) {
        return Error{parseResult.error()};
    }
    auto config = parseResult.value();

    auto defaults = getLatestConfigDefaults();
    auto additives = getLatestAdditiveDefaults();
    mergeMissingValues(defaults, additives);
    std::vector<std::string> addedKeys;

    // Determine missing keys
    for (const auto& [section, kv] : defaults) {
        auto& destSection = config[section]; // creates if missing (used later only if we add)
        bool sectionExists = (parseResult.value().find(section) != parseResult.value().end());
        for (const auto& [k, v] : kv) {
            bool missing = true;
            if (sectionExists) {
                const auto& existingSection = parseResult.value().at(section);
                missing = (existingSection.find(k) == existingSection.end());
            }
            if (missing) {
                addedKeys.emplace_back(section + "." + k);
                // Stage value
                destSection[k] = v;
            }
        }
    }

    if (addedKeys.empty()) {
        return addedKeys; // No changes needed
    }

    // Keep dimension keys aligned with whatever the install already stored.
    alignDimensionKeys(config, parseResult.value());

    if (dryRun) {
        return addedKeys;
    }

    // Backup if requested
    if (makeBackup) {
        auto backup = this->createBackup(configPath);
        if (!backup) {
            return Error{backup.error()};
        }
        spdlog::info("Created backup before update: {}", backup.value().string());
    }

    // Update version metadata
    auto now = std::chrono::system_clock::now();
    auto t = std::chrono::system_clock::to_time_t(now);
    std::stringstream ss;
    ss << formatLocalTime(t, "%Y-%m-%d");
    std::string migratedFrom = config["version"]["config_version"];
    if (migratedFrom.empty()) {
        migratedFrom = std::to_string(kLatestConfigVersion);
    }
    config["version"]["config_version"] = std::to_string(kLatestConfigVersion);
    config["version"]["migration_date"] = ss.str();
    config["version"]["migrated_from"] = migratedFrom;

    // Write updated config
    ConfigVersion latest;
    latest.major = kLatestConfigVersion;
    latest.minor = 0;
    latest.patch = 0;
    auto writeResult = writeTomlConfig(configPath, config, latest);
    if (!writeResult) {
        return Error{writeResult.error()};
    }

    spdlog::info("Config updated additively with {} keys", addedKeys.size());
    return addedKeys;
}

} // namespace yams::config
