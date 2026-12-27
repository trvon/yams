// Copyright 2025 The YAMS Authors
// SPDX-License-Identifier: GPL-3.0-or-later

// pi-lens-ignore: fatal error
#include <sqlite3.h>
#include <yams/common/fs_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/config/detail/config_parse_utils.h>
#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/daemon.h>
#include <yams/memory_sync/memory_sync_config.h>
#include <yams/vector/dim_resolver.h>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cstdlib>
#include <ctime>
#include <fstream>
#include <mutex>
#include <system_error>
#include <vector>

namespace yams::daemon {

namespace {

using yams::config::detail::parseDouble;
using yams::config::detail::parseSignedIntegral;
using yams::config::detail::parseTomlBool;
using yams::config::detail::parseUnsignedIntegral;
using yams::config::detail::trimView;

std::optional<std::size_t> parseSize(std::string_view raw) {
    return parseUnsignedIntegral<std::size_t>(raw);
}

std::optional<bool> parseBool01(std::string_view raw) {
    auto parsed = parseSignedIntegral<long long>(raw);
    if (!parsed) {
        return std::nullopt;
    }
    return *parsed != 0;
}

std::optional<bool> parseBoolValue(std::string_view raw) {
    return yams::config::detail::parseTomlBool(raw);
}

std::string embeddingDispatchEnvSignature() {
    static constexpr const char* kEnvNames[] = {
        "YAMS_EMBED_SELECTION_STRATEGY",
        "YAMS_EMBED_SELECTION_MODE",
        "YAMS_EMBED_MAX_CHUNKS_PER_DOC",
        "YAMS_EMBED_MAX_CHARS_PER_DOC",
        "YAMS_EMBED_SELECTION_HEADING_BOOST",
        "YAMS_EMBED_SELECTION_INTRO_BOOST",
        "YAMS_EMBED_CHUNK_STRATEGY",
        "YAMS_EMBED_CHUNK_PRESERVE_SENTENCES",
        "YAMS_EMBED_CHUNK_USE_TOKENS",
        "YAMS_EMBED_CHUNK_TARGET",
        "YAMS_EMBED_CHUNK_MAX",
        "YAMS_EMBED_CHUNK_MIN",
        "YAMS_EMBED_CHUNK_OVERLAP",
        "YAMS_EMBED_CHUNK_OVERLAP_PCT",
    };

    std::string signature;
    for (const auto* name : kEnvNames) {
        signature += name;
        signature += '=';
        signature += yams::config::getenv_copy(name);
        signature += '\n';
    }
    return signature;
}

std::string embeddingDispatchConfigSignature() {
    const auto path = ConfigResolver::resolveDefaultConfigPath();
    if (path.empty()) {
        return {};
    }

    std::string signature = path.string();
    signature += '|';
    try {
        const auto mtime = std::filesystem::last_write_time(path);
        signature += std::to_string(static_cast<long long>(mtime.time_since_epoch().count()));
    } catch (...) {
        signature += "mtime-error";
    }
    return signature;
}

std::optional<yams::vector::ChunkingStrategy> parseChunkingStrategy(const std::string& raw) {
    if (raw.empty()) {
        return std::nullopt;
    }
    std::string s = raw;
    std::transform(s.begin(), s.end(), s.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });

    if (s == "fixed" || s == "fixed_size") {
        return yams::vector::ChunkingStrategy::FIXED_SIZE;
    }
    if (s == "sentence" || s == "sentence_based") {
        return yams::vector::ChunkingStrategy::SENTENCE_BASED;
    }
    if (s == "paragraph" || s == "paragraph_based") {
        return yams::vector::ChunkingStrategy::PARAGRAPH_BASED;
    }
    if (s == "recursive" || s == "recursive_split") {
        return yams::vector::ChunkingStrategy::RECURSIVE;
    }
    if (s == "sliding" || s == "sliding_window") {
        return yams::vector::ChunkingStrategy::SLIDING_WINDOW;
    }
    if (s == "markdown" || s == "markdown_aware") {
        return yams::vector::ChunkingStrategy::MARKDOWN_AWARE;
    }
    return std::nullopt;
}

} // namespace

std::optional<size_t> ConfigResolver::readDbEmbeddingDim(const std::filesystem::path& dbPath) {
    namespace fs = std::filesystem;
    std::error_code ec;
    if (dbPath.empty() || !fs::exists(dbPath, ec))
        return std::nullopt;

    // Open strictly read-only without instantiating SqliteVecBackend: probing a single
    // dimension must not switch journal mode, create WAL/SHM sidecars, run schema migrations,
    // or scan all embedding BLOBs on startup.
    sqlite3* db = nullptr;
    if (sqlite3_open_v2(dbPath.string().c_str(), &db, SQLITE_OPEN_READONLY, nullptr) != SQLITE_OK) {
        sqlite3_close(db);
        return std::nullopt;
    }
    struct DbCloseGuard {
        sqlite3* handle;
        ~DbCloseGuard() { sqlite3_close(handle); }
    } closeGuard{db};

    {
        sqlite3_stmt* stmt = nullptr;
        static constexpr const char* kCheckTable =
            "SELECT name FROM sqlite_master WHERE type='table' AND name='vectors'";
        if (sqlite3_prepare_v2(db, kCheckTable, -1, &stmt, nullptr) != SQLITE_OK) {
            return std::nullopt;
        }
        const bool tableExists = (sqlite3_step(stmt) == SQLITE_ROW);
        sqlite3_finalize(stmt);
        if (!tableExists) {
            return std::nullopt;
        }
    }

    // V2.1+ fast path: read embedding_dim via idx_vectors_embedding_dim without reading BLOBs.
    {
        sqlite3_stmt* stmt = nullptr;
        static constexpr const char* kProbeDimCol =
            "SELECT embedding_dim FROM vectors "
            "WHERE embedding_dim IS NOT NULL AND embedding_dim > 0 LIMIT 1";
        if (sqlite3_prepare_v2(db, kProbeDimCol, -1, &stmt, nullptr) == SQLITE_OK) {
            if (sqlite3_step(stmt) == SQLITE_ROW) {
                const int64_t dim = sqlite3_column_int64(stmt, 0);
                sqlite3_finalize(stmt);
                if (dim > 0) {
                    return static_cast<size_t>(dim);
                }
            } else {
                sqlite3_finalize(stmt);
            }
        }
    }

    // Fallback for legacy V2.0 schemas (no embedding_dim column) or NULL/0 embedding_dim rows.
    {
        sqlite3_stmt* stmt = nullptr;
        static constexpr const char* kProbeBlobLen =
            "SELECT LENGTH(embedding) / 4 FROM vectors "
            "WHERE embedding IS NOT NULL AND LENGTH(embedding) >= 4 "
            "AND (LENGTH(embedding) % 4) = 0 LIMIT 1";
        if (sqlite3_prepare_v2(db, kProbeBlobLen, -1, &stmt, nullptr) != SQLITE_OK) {
            return std::nullopt;
        }
        std::optional<size_t> dim;
        if (sqlite3_step(stmt) == SQLITE_ROW) {
            const int64_t blobFloats = sqlite3_column_int64(stmt, 0);
            if (blobFloats > 0) {
                dim = static_cast<size_t>(blobFloats);
            }
        }
        sqlite3_finalize(stmt);
        return dim;
    }
}

std::optional<std::string>
ConfigResolver::readDbForeignEmbeddingSpace(const std::filesystem::path& dbPath,
                                            const std::string& identity) {
    namespace fs = std::filesystem;
    std::error_code ec;
    if (dbPath.empty() || !fs::exists(dbPath, ec))
        return std::nullopt;
    sqlite3* db = nullptr;
    if (sqlite3_open_v2(dbPath.string().c_str(), &db, SQLITE_OPEN_READONLY, nullptr) != SQLITE_OK) {
        sqlite3_close(db);
        return std::nullopt;
    }
    // Rows sorting after the identity, then rows before it (excluding NULL and '').
    static constexpr const char* kQueries[] = {
        "SELECT model_id FROM vectors WHERE model_id > ?1 LIMIT 1",
        "SELECT model_id FROM vectors WHERE model_id < ?1 AND model_id > '' LIMIT 1",
    };
    std::optional<std::string> foreign;
    for (const char* sql : kQueries) {
        sqlite3_stmt* stmt = nullptr;
        if (sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr) == SQLITE_OK) {
            sqlite3_bind_text(stmt, 1, identity.c_str(), static_cast<int>(identity.size()),
                              SQLITE_TRANSIENT);
            if (sqlite3_step(stmt) == SQLITE_ROW) {
                if (const auto* text = sqlite3_column_text(stmt, 0))
                    foreign = std::string(reinterpret_cast<const char*>(text));
            }
        }
        sqlite3_finalize(stmt);
        if (foreign)
            break;
    }
    sqlite3_close(db);
    return foreign;
}

std::optional<size_t> ConfigResolver::readVectorSentinelDim(const std::filesystem::path& dataDir) {
    try {
        namespace fs = std::filesystem;
        auto p = dataDir / "vectors_sentinel.json";
        if (!fs::exists(p))
            return std::nullopt;
        std::ifstream in(p);
        if (!in)
            return std::nullopt;
        nlohmann::json j;
        in >> j;
        if (j.contains("embedding_dim"))
            return j["embedding_dim"].get<size_t>();
    } catch (const std::exception& e) {
        spdlog::debug("Failed to read vector sentinel: {}", e.what());
    } catch (...) {
        spdlog::debug("Failed to read vector sentinel: unknown error");
    }
    return std::nullopt;
}

void ConfigResolver::writeVectorSentinel(const std::filesystem::path& dataDir, size_t dim,
                                         const std::string& /*tableName*/, int schemaVersion) {
    try {
        yams::common::ensureDirectories(dataDir);
        nlohmann::json j;
        j["embedding_dim"] = dim;
        j["schema_version"] = schemaVersion;
        j["written_at"] = std::time(nullptr);
        std::ofstream out(dataDir / "vectors_sentinel.json");
        if (out)
            out << j.dump(2);
    } catch (const std::exception& e) {
        spdlog::debug("Failed to write vector sentinel: {}", e.what());
    } catch (...) {
        spdlog::debug("Failed to write vector sentinel: unknown error");
    }
}

bool ConfigResolver::detectEmbeddingPreloadFlag(const DaemonConfig& config) {
    return resolveEmbeddingConfig(config, {}).preloadOnStartup;
}

ConfigResolver::EmbeddingSelectionPolicy ConfigResolver::resolveEmbeddingSelectionPolicy() {
    EmbeddingSelectionPolicy policy{};

    auto parseStrategy = [](const std::string& raw) {
        std::string value = raw;
        std::transform(value.begin(), value.end(), value.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        if (value == "intro_headings" || value == "intro+headings" ||
            value == "intro_headings_only") {
            return EmbeddingSelectionPolicy::Strategy::IntroHeadings;
        }
        return EmbeddingSelectionPolicy::Strategy::Ranked;
    };

    auto parseMode = [](const std::string& raw) {
        std::string value = raw;
        std::transform(value.begin(), value.end(), value.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        if (value == "full") {
            return EmbeddingSelectionPolicy::Mode::Full;
        }
        if (value == "adaptive") {
            return EmbeddingSelectionPolicy::Mode::Adaptive;
        }
        return EmbeddingSelectionPolicy::Mode::Budgeted;
    };

    auto parseSize = [](const std::string& raw, std::size_t fallback) {
        return parseUnsignedIntegral<std::size_t>(raw).value_or(fallback);
    };

    auto parseDouble = [](const std::string& raw, double fallback) {
        return yams::config::detail::parseDouble(raw).value_or(fallback);
    };

    try {
        auto cfgPath = resolveDefaultConfigPath();
        if (!cfgPath.empty()) {
            const auto kvPtr = yams::config::parse_simple_toml_cached(cfgPath);
            const auto& kv = *kvPtr;
            if (auto it = kv.find("embeddings.selection.strategy"); it != kv.end()) {
                policy.strategy = parseStrategy(it->second);
            }
            if (auto it = kv.find("embeddings.selection.mode"); it != kv.end()) {
                policy.mode = parseMode(it->second);
            }
            if (auto it = kv.find("embeddings.selection.max_chunks_per_doc"); it != kv.end()) {
                policy.maxChunksPerDoc = parseSize(it->second, policy.maxChunksPerDoc);
            }
            if (auto it = kv.find("embeddings.selection.max_chars_per_doc"); it != kv.end()) {
                policy.maxCharsPerDoc = parseSize(it->second, policy.maxCharsPerDoc);
            }
            if (auto it = kv.find("embeddings.selection.heading_boost"); it != kv.end()) {
                policy.headingBoost = parseDouble(it->second, policy.headingBoost);
            }
            if (auto it = kv.find("embeddings.selection.intro_boost"); it != kv.end()) {
                policy.introBoost = parseDouble(it->second, policy.introBoost);
            }
            if (auto it = kv.find("embeddings.selection.update_semantic_graph_during_ingest");
                it != kv.end()) {
                if (auto v = parseBoolValue(it->second); v.has_value()) {
                    policy.updateSemanticGraphDuringIngest = *v;
                }
            }
        }
    } catch (const std::exception& error) {
        spdlog::debug("Error reading embedding selection policy: {}", error.what());
    } catch (...) {
        spdlog::debug("Error reading embedding selection policy: unknown error");
    }

    // Env overrides (config component owns this precedence).
    if (auto value = yams::config::getenv_nonempty("YAMS_EMBED_SELECTION_STRATEGY")) {
        policy.strategy = parseStrategy(*value);
    }
    if (auto value = yams::config::getenv_nonempty("YAMS_EMBED_SELECTION_MODE")) {
        policy.mode = parseMode(*value);
    }
    policy.maxChunksPerDoc = yams::config::read_env_size("YAMS_EMBED_MAX_CHUNKS_PER_DOC")
                                 .valueOr(policy.maxChunksPerDoc);
    policy.maxCharsPerDoc =
        yams::config::read_env_size("YAMS_EMBED_MAX_CHARS_PER_DOC").valueOr(policy.maxCharsPerDoc);
    policy.headingBoost = yams::config::read_env_double("YAMS_EMBED_SELECTION_HEADING_BOOST")
                              .valueOr(policy.headingBoost);
    policy.introBoost = yams::config::read_env_double("YAMS_EMBED_SELECTION_INTRO_BOOST")
                            .valueOr(policy.introBoost);

    return policy;
}

ConfigResolver::EmbeddingChunkingPolicy ConfigResolver::resolveEmbeddingChunkingPolicy() {
    EmbeddingChunkingPolicy policy{};

    // Embedding pipeline defaults differ from generic chunker defaults.
    policy.strategy = yams::vector::ChunkingStrategy::PARAGRAPH_BASED;
    policy.config.preserve_sentences = false;
    policy.config.use_token_count = false;
    policy.config.strategy = yams::vector::ChunkingStrategy::PARAGRAPH_BASED;

    auto applyFromKv = [&](const yams::config::FlatTomlMap& kv) {
        if (auto it = kv.find("embeddings.chunking.strategy"); it != kv.end()) {
            if (auto s = parseChunkingStrategy(it->second); s) {
                policy.strategy = *s;
                policy.config.strategy = *s;
                policy.overridden = true;
            }
        }
        if (auto it = kv.find("embeddings.chunking.preserve_sentences"); it != kv.end()) {
            if (auto v = parseBool01(it->second); v) {
                policy.config.preserve_sentences = *v;
                policy.overridden = true;
            }
        }
        if (auto it = kv.find("embeddings.chunking.use_tokens"); it != kv.end()) {
            if (auto v = parseBool01(it->second); v) {
                policy.config.use_token_count = *v;
                policy.overridden = true;
            }
        }
        if (auto it = kv.find("embeddings.chunking.target"); it != kv.end()) {
            if (auto v = parseSize(it->second); v && *v > 0) {
                policy.config.target_chunk_size = *v;
                policy.overridden = true;
            }
        }
        if (auto it = kv.find("embeddings.chunking.max"); it != kv.end()) {
            if (auto v = parseSize(it->second); v && *v > 0) {
                policy.config.max_chunk_size = *v;
                policy.overridden = true;
            }
        }
        if (auto it = kv.find("embeddings.chunking.min"); it != kv.end()) {
            if (auto v = parseSize(it->second); v && *v > 0) {
                policy.config.min_chunk_size = *v;
                policy.overridden = true;
            }
        }
        if (auto it = kv.find("embeddings.chunking.overlap"); it != kv.end()) {
            if (auto v = parseSize(it->second); v) {
                policy.config.overlap_size = *v;
                if (*v == 0) {
                    policy.config.overlap_percentage = 0.0;
                }
                policy.overridden = true;
            }
        }
        if (auto it = kv.find("embeddings.chunking.overlap_pct"); it != kv.end()) {
            if (auto v = parseDouble(it->second); v) {
                double pct = *v;
                if (pct < 0.0) {
                    pct = 0.0;
                }
                if (pct > 1.0) {
                    pct = 1.0;
                }
                policy.config.overlap_percentage = pct;
                if (pct == 0.0) {
                    policy.config.overlap_size = 0;
                }
                policy.overridden = true;
            }
        }
    };

    // Config file (best-effort).
    try {
        auto cfgPath = resolveDefaultConfigPath();
        if (!cfgPath.empty()) {
            applyFromKv(*yams::config::parse_simple_toml_cached(cfgPath));
        }
    } catch (const std::exception& error) {
        spdlog::debug("Error reading embedding chunking policy: {}", error.what());
    } catch (...) {
        spdlog::debug("Error reading embedding chunking policy: unknown error");
    }

    // Env overrides (backwards compatible with existing embedding pipeline vars).
    if (auto value = yams::config::getenv_nonempty("YAMS_EMBED_CHUNK_STRATEGY")) {
        if (auto strategy = parseChunkingStrategy(*value)) {
            policy.strategy = *strategy;
            policy.config.strategy = *strategy;
            policy.overridden = true;
        }
    }
    if (auto value = yams::config::read_env_bool("YAMS_EMBED_CHUNK_PRESERVE_SENTENCES").value) {
        policy.config.preserve_sentences = *value;
        policy.overridden = true;
    }
    if (auto value = yams::config::read_env_bool("YAMS_EMBED_CHUNK_USE_TOKENS").value) {
        policy.config.use_token_count = *value;
        policy.overridden = true;
    }
    if (auto value = yams::config::read_env_size("YAMS_EMBED_CHUNK_TARGET").value;
        value && *value > 0) {
        policy.config.target_chunk_size = *value;
        policy.overridden = true;
    }
    if (auto value = yams::config::read_env_size("YAMS_EMBED_CHUNK_MAX").value;
        value && *value > 0) {
        policy.config.max_chunk_size = *value;
        policy.overridden = true;
    }
    if (auto value = yams::config::read_env_size("YAMS_EMBED_CHUNK_MIN").value;
        value && *value > 0) {
        policy.config.min_chunk_size = *value;
        policy.overridden = true;
    }
    if (auto value = yams::config::read_env_size("YAMS_EMBED_CHUNK_OVERLAP").value) {
        policy.config.overlap_size = *value;
        if (*value == 0) {
            policy.config.overlap_percentage = 0.0;
        }
        policy.overridden = true;
    }
    if (auto value = yams::config::read_env_float("YAMS_EMBED_CHUNK_OVERLAP_PCT").value) {
        const double percentage = std::clamp(static_cast<double>(*value), 0.0, 1.0);
        policy.config.overlap_percentage = percentage;
        if (percentage == 0.0) {
            policy.config.overlap_size = 0;
        }
        policy.overridden = true;
    }

    // Sanity: ensure min <= target <= max.
    if (policy.config.min_chunk_size > policy.config.max_chunk_size) {
        policy.config.max_chunk_size = policy.config.min_chunk_size;
    }
    if (policy.config.target_chunk_size < policy.config.min_chunk_size) {
        policy.config.target_chunk_size = policy.config.min_chunk_size;
    }
    if (policy.config.target_chunk_size > policy.config.max_chunk_size) {
        policy.config.target_chunk_size = policy.config.max_chunk_size;
    }

    return policy;
}

ConfigResolver::EmbeddingDispatchPolicy ConfigResolver::resolveEmbeddingDispatchPolicy() {
    struct CacheState {
        std::mutex mutex;
        std::optional<EmbeddingDispatchPolicy> value;
        std::string envSignature;
        std::string configSignature;
        std::chrono::steady_clock::time_point nextCheck;
    };

    static CacheState cache;
    static constexpr auto kCacheTtl = std::chrono::seconds(1);

    const auto now = std::chrono::steady_clock::now();
    std::lock_guard<std::mutex> lock(cache.mutex);
    if (cache.value && now < cache.nextCheck) {
        return *cache.value;
    }

    const auto envSignature = embeddingDispatchEnvSignature();
    const auto configSignature = embeddingDispatchConfigSignature();
    if (cache.value && envSignature == cache.envSignature &&
        configSignature == cache.configSignature) {
        cache.nextCheck = now + kCacheTtl;
        return *cache.value;
    }

    cache.value = EmbeddingDispatchPolicy{resolveEmbeddingSelectionPolicy(),
                                          resolveEmbeddingChunkingPolicy()};
    cache.envSignature = envSignature;
    cache.configSignature = configSignature;
    cache.nextCheck = now + kCacheTtl;
    return *cache.value;
}

std::string ConfigResolver::resolvePreferredModel(const DaemonConfig& config,
                                                  const std::filesystem::path& resolvedDataDir) {
    return resolveEmbeddingConfig(config, resolvedDataDir).preferredModel;
}

ResolvedEmbeddingConfig
ConfigResolver::resolveEmbeddingConfig(const DaemonConfig& config,
                                       const std::filesystem::path& resolvedDataDir) {
    namespace fs = std::filesystem;

    ResolvedEmbeddingConfig result;
    result.effectiveConfigPath =
        !config.configFilePath.empty() ? config.configFilePath : resolveDefaultConfigPath();

    std::shared_ptr<const yams::config::FlatTomlMap> valuesPtr;
    if (!result.effectiveConfigPath.empty()) {
        try {
            valuesPtr = yams::config::parse_simple_toml_cached(result.effectiveConfigPath);
        } catch (const std::exception& error) {
            result.warnings.push_back(fmt::format("unable to read embedding config '{}': {}",
                                                  result.effectiveConfigPath.string(),
                                                  error.what()));
        }
    }
    const yams::config::FlatTomlMap kEmptyValues;
    const auto& values = valuesPtr ? *valuesPtr : kEmptyValues;

    const auto configured = [&](std::string_view key) -> std::optional<std::string> {
        const auto it = values.find(std::string(key));
        if (it == values.end() || it->second.empty()) {
            return std::nullopt;
        }
        return it->second;
    };
    const auto normalizeBackend = [](std::string backend) {
        std::transform(backend.begin(), backend.end(), backend.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        if (backend == "onnx" || backend == "onnxruntime" || backend == "onnx-runtime" ||
            backend == "ort" || backend == "local_onnx") {
            return std::string{"onnxruntime"};
        }
        if (backend == "hybrid" || backend == "local") {
            return std::string{"daemon"};
        }
        return backend;
    };
    const auto noteConflict = [&](std::string_view field, std::string_view authoritativeKey,
                                  std::string_view authoritativeValue,
                                  std::string_view compatibilityKey,
                                  std::string_view compatibilityValue) {
        if (authoritativeValue == compatibilityValue) {
            return;
        }
        result.warnings.push_back(fmt::format(
            "embedding {} conflict: {}='{}' overrides compatibility key {}='{}'", field,
            authoritativeKey, authoritativeValue, compatibilityKey, compatibilityValue));
    };

    const auto canonicalBackend = configured("embeddings.backend");
    const auto runtimeBackend = configured("embeddings.runtime.backend");
    if (canonicalBackend && runtimeBackend) {
        noteConflict("backend", "embeddings.backend", normalizeBackend(*canonicalBackend),
                     "embeddings.runtime.backend", normalizeBackend(*runtimeBackend));
    }
    if (canonicalBackend) {
        result.backend = normalizeBackend(*canonicalBackend);
        result.provenance["backend"] = "config:embeddings.backend";
    } else if (runtimeBackend) {
        result.backend = normalizeBackend(*runtimeBackend);
        result.provenance["backend"] = "config:embeddings.runtime.backend";
    } else {
        result.backend = "auto";
        result.provenance["backend"] = "default:auto";
    }
    if (auto environmentBackend = yams::config::getenv_nonempty("YAMS_EMBED_BACKEND")) {
        const auto normalized = normalizeBackend(*environmentBackend);
        if ((canonicalBackend || runtimeBackend) && normalized != result.backend) {
            noteConflict("backend", "YAMS_EMBED_BACKEND", normalized, result.provenance["backend"],
                         result.backend);
        }
        result.backend = normalized;
        result.provenance["backend"] = "environment:YAMS_EMBED_BACKEND";
    }
    result.isTrainingFree = result.backend == "simeon";

    const auto canonicalModel = configured("embeddings.preferred_model");
    const auto runtimeModel = configured("embeddings.runtime.preferred_model");
    if (canonicalModel && runtimeModel) {
        noteConflict("preferred model", "embeddings.preferred_model", *canonicalModel,
                     "embeddings.runtime.preferred_model", *runtimeModel);
    }
    if (canonicalModel) {
        result.preferredModel = *canonicalModel;
        result.provenance["preferred_model"] = "config:embeddings.preferred_model";
    } else if (runtimeModel) {
        result.preferredModel = *runtimeModel;
        result.provenance["preferred_model"] = "config:embeddings.runtime.preferred_model";
    } else if (const auto preloadModels = configured("daemon.models.preload_models")) {
        static constexpr std::string_view kKnownModels[] = {"simeon-default",
                                                            "embeddinggemma-300m",
                                                            "all-MiniLM-L6-v2",
                                                            "all-mpnet-base-v2",
                                                            "jina-embeddings-v2-small-en",
                                                            "nomic-embed-text-v1",
                                                            "bge-small-en-v1.5",
                                                            "bge-base-en-v1.5"};
        for (const auto model : kKnownModels) {
            if (preloadModels->find(model) != std::string::npos) {
                result.preferredModel = model;
                result.provenance["preferred_model"] = "config:daemon.models.preload_models";
                break;
            }
        }
    }
    if (auto environmentModel = yams::config::getenv_nonempty("YAMS_PREFERRED_MODEL")) {
        if (!result.preferredModel.empty() && *environmentModel != result.preferredModel) {
            noteConflict("preferred model", "YAMS_PREFERRED_MODEL", *environmentModel,
                         result.provenance["preferred_model"], result.preferredModel);
        }
        result.preferredModel = *environmentModel;
        result.provenance["preferred_model"] = "environment:YAMS_PREFERRED_MODEL";
    }

    if (result.preferredModel.empty() && result.isTrainingFree) {
        result.preferredModel = "simeon-default";
        result.provenance["preferred_model"] = "default:simeon-default";
    }
    const auto isSimeonSentinel = [](const std::string& model) {
        return model == "simeon-default" || model == "simeon";
    };
    if (result.isTrainingFree && !result.preferredModel.empty() &&
        !isSimeonSentinel(result.preferredModel)) {
        const auto configuredModel = result.preferredModel;
        const auto configuredProvenance = result.provenance["preferred_model"];
        const auto warning = fmt::format(
            "backend '{}' is model-free but preferred_model '{}' is an ONNX model name; "
            "using 'simeon-default' instead",
            result.backend, configuredModel);
        spdlog::warn("[ConfigResolver] {}", warning);
        result.warnings.push_back(warning);
        result.preferredModel = "simeon-default";
        result.provenance["preferred_model"] =
            "normalization:simeon-backend(" + configuredProvenance + ")";
    } else if (!result.isTrainingFree && isSimeonSentinel(result.preferredModel)) {
        const auto rejectedModel = result.preferredModel;
        const auto warning = fmt::format(
            "preferred_model '{}' is a simeon sentinel but backend is '{}'; searching installed "
            "models instead",
            rejectedModel, result.backend);
        spdlog::warn("[ConfigResolver] {}", warning);
        result.warnings.push_back(warning);
        result.preferredModel.clear();
        result.provenance["preferred_model"] =
            "rejected:simeon-sentinel(" + result.provenance["preferred_model"] + ")";
    }

    if (result.preferredModel.empty() && !resolvedDataDir.empty()) {
        std::vector<std::string> availableModels;
        std::error_code error;
        const auto modelsDir = resolvedDataDir / "models";
        if (fs::is_directory(modelsDir, error)) {
            for (const auto& entry : fs::directory_iterator(modelsDir, error)) {
                if (entry.is_directory(error) && fs::exists(entry.path() / "model.onnx", error)) {
                    availableModels.push_back(entry.path().filename().string());
                }
            }
        }
        if (!availableModels.empty()) {
            std::sort(availableModels.begin(), availableModels.end());
            result.preferredModel = availableModels.front();
            result.provenance["preferred_model"] = "data_directory:models";
        }
    }

    if (const auto preload = configured("embeddings.preload_on_startup")) {
        if (const auto parsed = parseBoolValue(*preload)) {
            result.preloadOnStartup = *parsed;
            result.provenance["preload"] = "config:embeddings.preload_on_startup";
        } else {
            result.warnings.push_back(fmt::format(
                "invalid embeddings.preload_on_startup value '{}'; using false", *preload));
        }
    } else {
        result.provenance["preload"] = "default:false";
    }
    if (const auto environmentPreload =
            yams::config::read_env_bool("YAMS_EMBED_PRELOAD_ON_STARTUP").value) {
        result.preloadOnStartup = *environmentPreload;
        result.provenance["preload"] = "environment:YAMS_EMBED_PRELOAD_ON_STARTUP";
    }

    const auto applyRuntimeSize = [&](std::string_view key, std::optional<std::size_t>& target,
                                      std::string_view provenanceKey) {
        if (const auto raw = configured(key)) {
            if (const auto parsed = parseSize(*raw)) {
                target = parsed;
                result.provenance[std::string(provenanceKey)] = "config:" + std::string(key);
            } else {
                result.warnings.push_back(
                    fmt::format("invalid {} value '{}'; ignoring", key, *raw));
            }
        }
    };
    applyRuntimeSize("embeddings.runtime.batch_size", result.runtime.batchSize, "batch_size");
    if (!result.runtime.batchSize) {
        // Older configs spell this key under [embeddings]; honour it silently.
        applyRuntimeSize("embeddings.batch_size", result.runtime.batchSize, "batch_size");
    }
    applyRuntimeSize("embeddings.runtime.batch_target", result.runtime.batchTarget, "batch_target");
    if (const auto raw = configured("embeddings.runtime.repair_lock_timeout_ms")) {
        if (const auto parsed = parseUnsignedIntegral<std::uint64_t>(*raw)) {
            result.runtime.repairLockTimeoutMs = parsed;
            result.provenance["repair_lock_timeout_ms"] =
                "config:embeddings.runtime.repair_lock_timeout_ms";
        } else {
            result.warnings.push_back(fmt::format(
                "invalid embeddings.runtime.repair_lock_timeout_ms value '{}'; ignoring", *raw));
        }
    }
    if (const auto value = yams::config::read_env_size("YAMS_EMBED_BATCH").value) {
        result.runtime.batchSize = value;
        result.provenance["batch_size"] = "environment:YAMS_EMBED_BATCH";
    }
    if (const auto value = yams::config::read_env_size("YAMS_EMBED_BATCH_TARGET").value) {
        result.runtime.batchTarget = value;
        result.provenance["batch_target"] = "environment:YAMS_EMBED_BATCH_TARGET";
    }
    if (const auto value = yams::config::read_env_size("YAMS_REPAIR_LOCK_TIMEOUT_MS").value) {
        result.runtime.repairLockTimeoutMs = static_cast<std::uint64_t>(*value);
        result.provenance["repair_lock_timeout_ms"] = "environment:YAMS_REPAIR_LOCK_TIMEOUT_MS";
    }

    if (!resolvedDataDir.empty()) {
        if (const auto databaseDimension = readDbEmbeddingDim(resolvedDataDir / "vectors.db")) {
            result.dimension = databaseDimension;
            result.dimensionSource = EmbeddingDimensionSource::ExistingDatabase;
            result.provenance["dimension"] = "database:vectors.db";
        } else if (const auto sentinelDimension = readVectorSentinelDim(resolvedDataDir)) {
            result.dimension = sentinelDimension;
            result.dimensionSource = EmbeddingDimensionSource::Sentinel;
            result.provenance["dimension"] = "sentinel:vectors_sentinel.json";
        }
    }
    if (!result.dimension) {
        static constexpr std::string_view kDimensionKeys[] = {
            "embeddings.embedding_dim", "vector_database.embedding_dim", "vector_index.dimension"};
        std::optional<std::size_t> selectedDimension;
        std::string selectedKey;
        for (const auto key : kDimensionKeys) {
            const auto raw = configured(key);
            if (!raw) {
                continue;
            }
            const auto parsed = parseSize(*raw);
            if (!parsed || *parsed == 0) {
                result.warnings.push_back(
                    fmt::format("invalid {} value '{}'; ignoring", key, *raw));
                continue;
            }
            if (!selectedDimension) {
                selectedDimension = parsed;
                selectedKey = key;
            } else if (*selectedDimension != *parsed) {
                noteConflict("dimension", selectedKey, std::to_string(*selectedDimension), key,
                             std::to_string(*parsed));
            }
        }
        if (!selectedDimension && result.isTrainingFree) {
            if (const auto raw = configured("embeddings.simeon.output_dim")) {
                if (const auto parsed = parseSize(*raw); parsed && *parsed > 0) {
                    selectedDimension = parsed;
                    selectedKey = "embeddings.simeon.output_dim";
                }
            }
        }
        if (selectedDimension) {
            result.dimension = selectedDimension;
            result.dimensionSource = EmbeddingDimensionSource::Config;
            result.provenance["dimension"] = "config:" + selectedKey;
        }
    }
    if (!result.dimension) {
        if (const auto environmentDimension = yams::config::read_env_size("YAMS_EMBED_DIM").value;
            environmentDimension && *environmentDimension > 0) {
            result.dimension = environmentDimension;
            result.dimensionSource = EmbeddingDimensionSource::Environment;
            result.provenance["dimension"] = "environment:YAMS_EMBED_DIM";
        }
    }
    if (!result.dimension && !resolvedDataDir.empty() && !result.preferredModel.empty()) {
        const auto modelDirectory = resolvedDataDir / "models" / result.preferredModel;
        if (const auto modelConfigDimension =
                yams::vector::dimres::dim_from_model_config(modelDirectory)) {
            result.dimension = modelConfigDimension;
            result.dimensionSource = EmbeddingDimensionSource::ModelConfig;
            result.provenance["dimension"] = "model_config:" + result.preferredModel;
        } else if (const auto modelNameDimension =
                       yams::vector::dimres::dim_from_model_name(result.preferredModel)) {
            result.dimension = modelNameDimension;
            result.dimensionSource = EmbeddingDimensionSource::ModelName;
            result.provenance["dimension"] = "model_name:" + result.preferredModel;
        }
    }
    if (!result.dimension) {
        result.provenance["dimension"] = "unresolved";
    }

    if (result.backend == "onnxruntime" && !result.preferredModel.empty() &&
        !isSimeonSentinel(result.preferredModel) && !resolvedDataDir.empty()) {
        const auto modelPath = resolvedDataDir / "models" / result.preferredModel / "model.onnx";
        std::error_code error;
        if (!fs::exists(modelPath, error)) {
            const auto warning = fmt::format(
                "backend 'onnxruntime' selected but model file not found: {} (download with: yams "
                "model --download {})",
                modelPath.string(), result.preferredModel);
            spdlog::warn("[ConfigResolver] {}", warning);
            result.warnings.push_back(warning);
        }
    }

    result.runtime.backend = result.backend;
    if (!result.preferredModel.empty()) {
        result.runtime.preferredModel = result.preferredModel;
    }
    result.policyIdentity =
        fmt::format("{}:{}:{}", result.backend,
                    result.preferredModel.empty() ? "unresolved" : result.preferredModel,
                    result.dimension ? std::to_string(*result.dimension) : "unresolved");
    return result;
}

ConfigResolver::EmbeddingRuntimePolicy ConfigResolver::resolveEmbeddingRuntimePolicy() {
    // One resolver, one parse policy: project the typed resolution onto the compatibility
    // shape that library callers without a DaemonConfig still consume.
    DaemonConfig config;
    const auto resolved = resolveEmbeddingConfig(config, {});
    EmbeddingRuntimePolicy policy = resolved.runtime;
    if (!resolved.backend.empty()) {
        policy.backend = resolved.backend;
    }
    if (!resolved.preferredModel.empty()) {
        policy.preferredModel = resolved.preferredModel;
    }
    return policy;
}

ConfigResolver::QueryLogPolicy ConfigResolver::resolveQueryLogPolicy() {
    QueryLogPolicy policy;
    try {
        const auto cfgPath = resolveDefaultConfigPath();
        if (!cfgPath.empty()) {
            const auto kvPtr = yams::config::parse_simple_toml_cached(cfgPath);
            const auto& kv = *kvPtr;
            if (auto it = kv.find("search.query_log.enabled"); it != kv.end()) {
                policy.enabled = parseBoolValue(it->second).value_or(policy.enabled);
            }
            if (auto it = kv.find("search.query_log.max_entries"); it != kv.end()) {
                // The whole value must be an unsigned number no larger than the hard cap;
                // anything else keeps the default instead of silently changing retention.
                const auto parsed = parseSize(trimView(it->second));
                if (parsed && *parsed <= QueryLogPolicy::kMaxEntriesLimit) {
                    policy.maxEntries = *parsed;
                } else {
                    spdlog::warn("[search.query_log] max_entries must be a number up to {}; "
                                 "keeping {}",
                                 QueryLogPolicy::kMaxEntriesLimit, policy.maxEntries);
                }
            }
        }
    } catch (const std::exception& e) {
        spdlog::debug("[search.query_log] config read failed: {}", e.what());
    }
    return policy;
}

ConfigResolver::TopologyRoutingPolicy ConfigResolver::resolveTopologyRoutingPolicy() {
    TopologyRoutingPolicy policy;

    try {
        const auto cfgPath = resolveDefaultConfigPath();
        if (!cfgPath.empty()) {
            const auto kvPtr = yams::config::parse_simple_toml_cached(cfgPath);
            const auto& kv = *kvPtr;
            auto parseFloat = [](std::string_view s) -> std::optional<float> {
                if (const auto d = parseDouble(s); d.has_value()) {
                    return static_cast<float>(*d);
                }
                return std::nullopt;
            };
            if (auto it = kv.find("search.topology.mode"); it != kv.end()) {
                policy.mode = std::string(trimView(it->second));
            }
            if (auto it = kv.find("search.topology.vector_policy"); it != kv.end()) {
                policy.vectorPolicy = std::string(trimView(it->second));
            }
            if (auto it = kv.find("search.evaluation.allow_uncertified_routes"); it != kv.end()) {
                policy.allowUncertifiedRouteOnly = parseBoolValue(it->second);
            }
            if (auto it = kv.find("search.topology.enable_weak_query_routing"); it != kv.end()) {
                policy.enableWeakQueryRouting = parseBoolValue(it->second);
            }
            if (auto it = kv.find("search.topology.min_clusters"); it != kv.end()) {
                policy.minClusters = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.max_clusters"); it != kv.end()) {
                policy.maxClusters = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.max_seed_documents"); it != kv.end()) {
                policy.maxSeedDocuments = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.representative_limit"); it != kv.end()) {
                policy.representativeLimit = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.ann_candidate_limit"); it != kv.end()) {
                policy.annCandidateLimit = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.bq_candidate_limit"); it != kv.end()) {
                policy.bqCandidateLimit = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.bq_prefix_dim"); it != kv.end()) {
                policy.bqPrefixDimension = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.bq_rotation"); it != kv.end()) {
                policy.bqRotation = std::string(trimView(it->second));
            }
            if (auto it = kv.find("search.topology.graph_community_source");
                it != kv.end() && !it->second.empty()) {
                policy.graphCommunitySource = it->second;
            }
            if (auto it = kv.find("search.topology.adaptive_probe_score_gap"); it != kv.end()) {
                policy.adaptiveProbeScoreGap = parseFloat(it->second);
            }
            if (auto it = kv.find("search.topology.narrow_min_boundary_margin"); it != kv.end()) {
                policy.narrowMinBoundaryMargin = parseFloat(it->second);
            }
            if (auto it = kv.find("search.topology.max_docs"); it != kv.end()) {
                policy.maxDocs = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.road_hops"); it != kv.end()) {
                policy.roadHops = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.road_beam_width"); it != kv.end()) {
                policy.roadBeamWidth = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.road_walk_window"); it != kv.end()) {
                policy.roadWalkWindow = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.expansion_output_limit"); it != kv.end()) {
                policy.expansionOutputLimit = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.medoid_boost"); it != kv.end()) {
                policy.medoidBoost = parseFloat(it->second);
            }
            if (auto it = kv.find("search.topology.evidence_weight"); it != kv.end()) {
                policy.evidenceWeight = parseFloat(it->second);
            }
            if (auto it = kv.find("search.topology.route_scoring"); it != kv.end()) {
                policy.routeScoring = std::string(trimView(it->second));
            }
            if (auto it = kv.find("search.topology.sparse_dense_alpha"); it != kv.end()) {
                policy.sparseDenseAlpha = parseFloat(it->second);
            }
            if (auto it = kv.find("search.topology.min_route_score"); it != kv.end()) {
                policy.minRouteScore = parseFloat(it->second);
            }
            if (auto it = kv.find("search.topology.route_calibration_fingerprint");
                it != kv.end()) {
                policy.routeCalibrationFingerprint = std::string(trimView(it->second));
            }
            if (auto it = kv.find("search.topology.route_calibration_policy_fingerprint");
                it != kv.end()) {
                policy.routeCalibrationPolicyFingerprint = std::string(trimView(it->second));
            }
            if (auto it = kv.find("search.topology.route_calibration_dataset_identity");
                it != kv.end()) {
                policy.routeCalibrationDatasetIdentity = std::string(trimView(it->second));
            }
            if (auto it = kv.find("search.topology.route_calibration_queries"); it != kv.end()) {
                policy.routeCalibrationQueries = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.route_calibration_protected_candidates");
                it != kv.end()) {
                policy.routeCalibrationProtectedCandidates = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.route_calibration_missed_protected_candidates");
                it != kv.end()) {
                policy.routeCalibrationMissedProtectedCandidates = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.route_min_calibration_queries");
                it != kv.end()) {
                policy.routeMinCalibrationQueries = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.route_max_misses_per_thousand");
                it != kv.end()) {
                policy.routeMaxMissesPerThousand = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.route_calibration_min_boundary_margin");
                it != kv.end()) {
                policy.routeCalibrationMinBoundaryMargin = parseFloat(it->second);
            }
            if (auto it = kv.find("search.topology.route_calibration_min_seed_hits");
                it != kv.end()) {
                policy.routeCalibrationMinSeedHits = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.route_work_max_rows_visited"); it != kv.end()) {
                policy.routeWorkMaxRowsVisited = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.route_work_max_exact_distance_evaluations");
                it != kv.end()) {
                policy.routeWorkMaxExactDistanceEvaluations = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.route_work_max_ann_candidates");
                it != kv.end()) {
                policy.routeWorkMaxAnnCandidates = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.expansion_source"); it != kv.end()) {
                policy.expansionSource = std::string(trimView(it->second));
            }
            if (auto it = kv.find("search.topology.graph_neighbor_min_score"); it != kv.end()) {
                policy.graphNeighborMinScore = parseFloat(it->second);
            }
            if (auto it = kv.find("search.topology.graph_neighbor_reciprocal_only");
                it != kv.end()) {
                policy.graphNeighborReciprocalOnly = parseBoolValue(it->second);
            }
            if (auto it = kv.find("search.topology.graph_weighted_seed_ranking"); it != kv.end()) {
                policy.graphWeightedSeedRanking = parseBoolValue(it->second);
            }
            if (auto it = kv.find("search.topology.graph_vector_seed_probe"); it != kv.end()) {
                policy.graphVectorSeedProbe = parseSize(it->second);
            }
            if (auto it = kv.find("search.topology.rrf_k"); it != kv.end()) {
                policy.rrfK = parseFloat(it->second);
            }
            if (auto it = kv.find("search.fusion_strategy"); it != kv.end()) {
                policy.fusionStrategy = std::string(trimView(it->second));
            }
            if (auto it = kv.find("search.rerank_top_k"); it != kv.end()) {
                policy.rerankTopK = parseSize(it->second);
            }
            if (auto it = kv.find("search.rerank_snippet_max_chars"); it != kv.end()) {
                policy.rerankSnippetMaxChars = parseSize(it->second);
            }
            if (auto it = kv.find("search.lexical_floor_top_n"); it != kv.end()) {
                policy.lexicalFloorTopN = parseSize(it->second);
            }
            if (auto it = kv.find("search.vector_weight"); it != kv.end()) {
                policy.vectorWeight = parseFloat(it->second);
            }
            if (auto it = kv.find("search.lexical_rerank_depth"); it != kv.end()) {
                policy.lexicalRerankDepth = parseSize(it->second);
            }
            if (auto it = kv.find("search.lexical_rerank_weight"); it != kv.end()) {
                policy.lexicalRerankWeight = parseFloat(it->second);
            }
            if (auto it = kv.find("search.v2.prose_lexical_weight"); it != kv.end()) {
                policy.v2ProseLexicalWeight = parseFloat(it->second);
            }
            if (auto it = kv.find("search.v2.code_lexical_weight"); it != kv.end()) {
                policy.v2CodeLexicalWeight = parseFloat(it->second);
            }
            if (auto it = kv.find("search.v2.simeon_lexical_blend"); it != kv.end()) {
                policy.v2SimeonLexicalBlend = parseFloat(it->second);
            }
            if (auto it = kv.find("search.v2.candidate_limit"); it != kv.end()) {
                policy.v2CandidateLimit = parseSize(it->second);
            }
            if (auto it = kv.find("search.v2.enable_simeon_lexical"); it != kv.end()) {
                policy.v2EnableSimeonLexical = parseBoolValue(it->second);
            }
            if (auto it = kv.find("search.v2.enable_vector"); it != kv.end()) {
                policy.v2EnableVector = parseBoolValue(it->second);
            }
            if (auto it = kv.find("search.v2.auto_tune_from_corpus"); it != kv.end()) {
                policy.v2AutoTuneFromCorpus = parseBoolValue(it->second);
            }
            if (auto it = kv.find("search.v2.enable_qpp_alpha"); it != kv.end()) {
                policy.v2EnableQppAlpha = parseBoolValue(it->second);
            }
            if (auto it = kv.find("search.v2.rerank_top_k"); it != kv.end()) {
                policy.v2RerankTopK = parseSize(it->second);
            }
            if (auto it = kv.find("search.v2.rerank_blend"); it != kv.end()) {
                policy.v2RerankBlend = parseFloat(it->second);
            }
            if (auto it = kv.find("search.directory_prior.enable"); it != kv.end()) {
                policy.enableDirectoryPrior = parseBoolValue(it->second);
            }
            if (auto it = kv.find("search.directory_prior.weight"); it != kv.end()) {
                policy.directoryPriorWeight = parseFloat(it->second);
            }
            if (auto it = kv.find("search.directory_prior.min_dirs"); it != kv.end()) {
                policy.directoryPriorMinDirs = parseSize(it->second);
            }
            if (auto it = kv.find("search.selective_filter_pushdown"); it != kv.end()) {
                policy.enableSelectiveFilterPushdown = parseBoolValue(it->second);
            }
        }
    } catch (const std::exception& e) {
        spdlog::debug("Error reading config for topology routing policy: {}", e.what());
    }

    if (auto value =
            yams::config::read_env_bool("YAMS_SEARCH_ENABLE_TOPOLOGY_WEAK_ROUTING").value) {
        policy.enableWeakQueryRouting = value;
    }
    if (auto value = yams::config::read_env_size("YAMS_SEARCH_TOPOLOGY_MAX_CLUSTERS").value) {
        policy.maxClusters = value;
    }
    if (auto value = yams::config::read_env_size("YAMS_SEARCH_TOPOLOGY_MAX_DOCS").value) {
        policy.maxDocs = value;
    }
    if (auto value = yams::config::read_env_float("YAMS_SEARCH_TOPOLOGY_MEDOID_BOOST").value) {
        policy.medoidBoost = value;
    }
    if (auto value = yams::config::getenv_nonempty("YAMS_SEARCH_TOPOLOGY_ROUTE_SCORING")) {
        policy.routeScoring = std::string(trimView(*value));
    }
    if (auto value =
            yams::config::read_env_float("YAMS_SEARCH_TOPOLOGY_SPARSE_DENSE_ALPHA").value) {
        policy.sparseDenseAlpha = value;
    }
    if (auto value = yams::config::read_env_float("YAMS_SEARCH_TOPOLOGY_MIN_ROUTE_SCORE").value) {
        policy.minRouteScore = value;
    }
    if (auto value = yams::config::getenv_nonempty("YAMS_SEARCH_TOPOLOGY_EXPANSION_SOURCE")) {
        policy.expansionSource = std::string(trimView(*value));
    }
    if (auto value =
            yams::config::read_env_float("YAMS_SEARCH_TOPOLOGY_GRAPH_NEIGHBOR_MIN_SCORE").value) {
        policy.graphNeighborMinScore = value;
    }
    if (auto value =
            yams::config::read_env_bool("YAMS_SEARCH_TOPOLOGY_GRAPH_NEIGHBOR_RECIPROCAL_ONLY")
                .value) {
        policy.graphNeighborReciprocalOnly = value;
    }
    if (auto value =
            yams::config::read_env_size("YAMS_SEARCH_TOPOLOGY_GRAPH_VECTOR_SEED_PROBE").value) {
        policy.graphVectorSeedProbe = value;
    }

    return policy;
}

ConfigResolver::TopologyEnginePolicy ConfigResolver::resolveTopologyEnginePolicy() {
    TopologyEnginePolicy policy;

    try {
        const auto cfgPath = resolveDefaultConfigPath();
        const auto kvPtr = cfgPath.empty() ? std::make_shared<const yams::config::FlatTomlMap>()
                                           : yams::config::parse_simple_toml_cached(cfgPath);
        const auto& kv = *kvPtr;

        if (auto it = kv.find("topology.engine"); it != kv.end()) {
            if (!it->second.empty()) {
                policy.engine = it->second;
            }
        }
        if (auto it = kv.find("topology.routing_representatives"); it != kv.end()) {
            policy.routingRepresentativeCount = parseSize(it->second);
        }
        if (auto it = kv.find("topology.route_fit.enabled"); it != kv.end()) {
            policy.routeFitEnabled = parseBoolValue(it->second);
        }
        if (auto it = kv.find("topology.route_fit.max_logged_queries"); it != kv.end()) {
            policy.routeFitMaxLoggedQueries = parseSize(it->second);
        }
        if (auto it = kv.find("topology.route_fit.max_generated_queries"); it != kv.end()) {
            policy.routeFitMaxGeneratedQueries = parseSize(it->second);
        }
        if (auto it = kv.find("topology.representative_rule"); it != kv.end()) {
            policy.representativeRule =
                topology::parseRepresentativeRule(std::string(trimView(it->second)));
            if (!policy.representativeRule) {
                spdlog::warn("Ignoring topology.representative_rule='{}': expected degree or "
                             "medoid",
                             it->second);
            }
        }
        if (auto it = kv.find("topology.sgc_hops"); it != kv.end()) {
            policy.sgcHops = parseSize(it->second);
        }
        if (auto it = kv.find("topology.dirty_region_expansion"); it != kv.end()) {
            policy.dirtyRegionExpansion = topology::parseDirtyRegionExpansionMode(it->second);
            if (!policy.dirtyRegionExpansion) {
                spdlog::warn("Ignoring topology.dirty_region_expansion='{}': expected "
                             "neighbors_only, prior_cluster_and_neighbors or adaptive",
                             it->second);
            }
        }
        if (auto it = kv.find("topology.sgc_normalize"); it != kv.end()) {
            policy.sgcNormalize = parseBoolValue(it->second);
        }
        if (auto it = kv.find("topology.boundary_spill"); it != kv.end()) {
            policy.boundarySpillEnabled = parseBoolValue(it->second);
        }
        if (auto it = kv.find("topology.boundary_spill_limit"); it != kv.end()) {
            policy.boundarySpillLimit = parseSize(it->second);
        }
        if (auto it = kv.find("topology.boundary_spill_distance_ratio"); it != kv.end()) {
            policy.boundarySpillDistanceRatio = parseDouble(it->second);
        }
        if (auto it = kv.find("topology.boundary_spill_residual_penalty"); it != kv.end()) {
            policy.boundarySpillResidualPenalty = parseDouble(it->second);
        }
        if (auto it = kv.find("topology.road_max_per_cluster"); it != kv.end()) {
            policy.roadMaxPerCluster = parseSize(it->second);
        }
        if (auto it = kv.find("topology.road_order"); it != kv.end()) {
            policy.roadOrder = topology::parseRoadOrderKind(std::string(trimView(it->second)));
            if (!policy.roadOrder) {
                spdlog::warn("Ignoring topology.road_order='{}': expected none, time, session or "
                             "similarity_chain",
                             it->second);
            }
        }
        if (auto it = kv.find("topology.features.entity_fusion"); it != kv.end()) {
            policy.featureEntityFusion = parseBoolValue(it->second);
        }
        if (auto it = kv.find("topology.features.entity_signature_k"); it != kv.end()) {
            policy.featureEntitySignatureK = parseSize(it->second);
        }
        if (auto it = kv.find("topology.features.entity_fusion_alpha"); it != kv.end()) {
            if (auto value = parseDouble(it->second); value.has_value()) {
                policy.featureEntityFusionAlpha = static_cast<float>(*value);
            }
        }
        if (auto it = kv.find("topology.features.entity_min_confidence"); it != kv.end()) {
            if (auto value = parseDouble(it->second); value.has_value()) {
                policy.featureEntityMinConfidence = static_cast<float>(*value);
            }
        }
        if (auto it = kv.find("topology.features.matryoshka_coarse_view"); it != kv.end()) {
            policy.featureMatryoshkaCoarseView = parseBoolValue(it->second);
        }
        if (auto it = kv.find("topology.features.matryoshka_target_dim"); it != kv.end()) {
            policy.featureMatryoshkaTargetDim = parseSize(it->second);
        }
        if (auto it = kv.find("topology.features.minhash_sketch"); it != kv.end()) {
            policy.featureMinHashSketch = parseBoolValue(it->second);
        }
        if (auto it = kv.find("topology.features.minhash_sketch_dim"); it != kv.end()) {
            policy.featureMinHashSketchDim = parseSize(it->second);
        }
        if (auto it = kv.find("topology.features.minhash_alpha"); it != kv.end()) {
            if (auto value = parseDouble(it->second); value.has_value()) {
                policy.featureMinHashAlpha = static_cast<float>(*value);
            }
        }
    } catch (const std::exception& e) {
        spdlog::debug("Error reading config for topology engine policy: {}", e.what());
    }

    const auto applyBoolEnv = [](const char* name, std::optional<bool>& target) {
        if (const auto value = parseBoolValue(yams::config::getenv_copy(name)); value.has_value()) {
            target = value;
        }
    };
    const auto applySizeEnv = [](const char* name, std::optional<std::size_t>& target) {
        if (const auto value = parseSize(yams::config::getenv_copy(name)); value.has_value()) {
            target = value;
        }
    };
    const auto applyFloatEnv = [](const char* name, std::optional<float>& target) {
        if (const auto value = parseDouble(yams::config::getenv_copy(name)); value.has_value()) {
            target = static_cast<float>(*value);
        }
    };
    applyBoolEnv("YAMS_TOPOLOGY_FEATURE_ENTITY_FUSION", policy.featureEntityFusion);
    applySizeEnv("YAMS_TOPOLOGY_FEATURE_ENTITY_K", policy.featureEntitySignatureK);
    applyFloatEnv("YAMS_TOPOLOGY_FEATURE_ENTITY_ALPHA", policy.featureEntityFusionAlpha);
    applyFloatEnv("YAMS_TOPOLOGY_FEATURE_ENTITY_MIN_CONF", policy.featureEntityMinConfidence);
    applyBoolEnv("YAMS_TOPOLOGY_FEATURE_MATRYOSHKA", policy.featureMatryoshkaCoarseView);
    applySizeEnv("YAMS_TOPOLOGY_FEATURE_MATRYOSHKA_DIM", policy.featureMatryoshkaTargetDim);
    applyBoolEnv("YAMS_TOPOLOGY_FEATURE_MINHASH", policy.featureMinHashSketch);
    applySizeEnv("YAMS_TOPOLOGY_FEATURE_MINHASH_DIM", policy.featureMinHashSketchDim);
    applyFloatEnv("YAMS_TOPOLOGY_FEATURE_MINHASH_ALPHA", policy.featureMinHashAlpha);

    return policy;
}

ConfigResolver::TopologyTunerPolicy ConfigResolver::resolveTopologyTunerPolicy() {
    TopologyTunerPolicy policy;

    try {
        namespace fs = std::filesystem;
        fs::path cfgPath = resolveDefaultConfigPath();
        if (cfgPath.empty()) {
            return policy;
        }

        const auto kvPtr = yams::config::parse_simple_toml_cached(cfgPath);
        const auto& kv = *kvPtr;

        if (auto it = kv.find("topology.tuner.enabled"); it != kv.end()) {
            policy.enabled = ConfigResolver::envTruthy(it->second.c_str());
        }
        if (auto it = kv.find("topology.tuner.cooldown_minutes"); it != kv.end())
            policy.cooldownMinutes = parseUnsignedIntegral<std::uint32_t>(it->second);
        if (auto it = kv.find("topology.tuner.doc_count_delta"); it != kv.end())
            policy.docCountDelta = parseSize(it->second);
        if (auto it = kv.find("topology.tuner.reward.alpha_singleton"); it != kv.end()) {
            policy.rewardAlphaSingleton = parseDouble(it->second);
        }
        if (auto it = kv.find("topology.tuner.reward.beta_giant_cluster"); it != kv.end()) {
            policy.rewardBetaGiantCluster = parseDouble(it->second);
        }
        if (auto it = kv.find("topology.tuner.reward.gamma_gini_deviation"); it != kv.end()) {
            policy.rewardGammaGiniDeviation = parseDouble(it->second);
        }
        if (auto it = kv.find("topology.tuner.reward.delta_intra_edge"); it != kv.end()) {
            policy.rewardDeltaIntraEdge = parseDouble(it->second);
        }
        if (auto it = kv.find("topology.tuner.reward_mode"); it != kv.end()) {
            if (!it->second.empty()) {
                policy.rewardMode = it->second;
            }
        }
        if (auto it = kv.find("topology.tuner.persistence_sample_size"); it != kv.end())
            policy.persistenceSampleSize = parseSize(it->second);
    } catch (const std::exception& e) {
        spdlog::debug("Error reading config for topology tuner policy: {}", e.what());
    }

    return policy;
}

ConfigResolver::RerankerBackendPolicy
ConfigResolver::resolveRerankerBackendPolicy(const DaemonConfig& config) {
    RerankerBackendPolicy policy;

    auto normalize = [](std::string value) {
        std::transform(value.begin(), value.end(), value.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        return value;
    };

    try {
        const auto cfgPath =
            !config.configFilePath.empty() ? config.configFilePath : resolveDefaultConfigPath();
        if (!cfgPath.empty()) {
            const auto kvPtr = yams::config::parse_simple_toml_cached(cfgPath);
            const auto& kv = *kvPtr;
            if (auto it = kv.find("search.reranker_backend");
                it != kv.end() && !it->second.empty()) {
                policy.backend = normalize(it->second);
            }
            if (auto it = kv.find("search.simeon_rerank_outer_maxsim");
                it != kv.end() && !it->second.empty()) {
                policy.simeonOuterMaxSim = parseTomlBool(it->second);
            }
            return policy;
        }
    } catch (const std::exception& e) {
        spdlog::debug("Error reading config for reranker backend: {}", e.what());
    }

    return policy;
}

ConfigResolver::InstrumentationPolicy
ConfigResolver::resolveInstrumentationPolicy(const DaemonConfig& config) {
    InstrumentationPolicy policy;

    auto normalize = [](std::string value) {
        std::transform(value.begin(), value.end(), value.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        return value;
    };
    auto readBool = [](const yams::config::FlatTomlMap& kv,
                       const char* key) -> std::optional<bool> {
        auto it = kv.find(key);
        if (it == kv.end()) {
            return std::nullopt;
        }
        return parseTomlBool(it->second);
    };
    auto readU64 = [](const yams::config::FlatTomlMap& kv,
                      const char* key) -> std::optional<std::uint64_t> {
        auto it = kv.find(key);
        if (it == kv.end()) {
            return std::nullopt;
        }
        try {
            return static_cast<std::uint64_t>(std::stoull(it->second));
        } catch (const std::exception&) {
            return std::nullopt;
        }
    };

    std::optional<bool> suppressAutoRepair;
    std::optional<bool> suppressSimeonLexicalBuild;
    std::optional<bool> suppressVectorIndexBuild;

    try {
        const auto cfgPath =
            !config.configFilePath.empty() ? config.configFilePath : resolveDefaultConfigPath();
        if (!cfgPath.empty()) {
            const auto kvPtr = yams::config::parse_simple_toml_cached(cfgPath);
            const auto& kv = *kvPtr;
            if (auto it = kv.find("daemon.instrumentation.profile");
                it != kv.end() && !it->second.empty()) {
                policy.profile = normalize(it->second);
            }
            suppressAutoRepair = readBool(kv, "daemon.instrumentation.suppress_auto_repair");
            suppressSimeonLexicalBuild =
                readBool(kv, "daemon.instrumentation.suppress_simeon_lexical_build");
            suppressVectorIndexBuild =
                readBool(kv, "daemon.instrumentation.suppress_vector_index_build");
            if (auto warnMb = readU64(kv, "daemon.instrumentation.msl_stack_log_warn_mb")) {
                policy.mslStackLogWarnBytes = *warnMb * 1024ULL * 1024ULL;
            }
            if (auto warnBytes = readU64(kv, "daemon.instrumentation.msl_stack_log_warn_bytes")) {
                policy.mslStackLogWarnBytes = *warnBytes;
            }
        }
    } catch (const std::exception& e) {
        spdlog::debug("Error reading config for instrumentation policy: {}", e.what());
    }

    const bool mslActive =
        yams::config::read_env_bool("MallocStackLogging").valueOr(false) ||
        yams::config::read_env_bool("MallocStackLoggingNoCompact").valueOr(false);
    if (policy.profile.empty()) {
        policy.profile = "auto";
    }
    policy.profile = normalize(policy.profile);
    if (policy.profile == "msl") {
        policy.profile = "memory";
    }

    policy.memoryProfileActive = policy.profile == "memory" ||
                                 policy.profile == "memory_instrumentation" ||
                                 (policy.profile == "auto" && mslActive);

    const bool defaultSuppress = policy.memoryProfileActive;
    policy.suppressAutoRepair = suppressAutoRepair.value_or(defaultSuppress);
    policy.suppressSimeonLexicalBuild = suppressSimeonLexicalBuild.value_or(defaultSuppress);
    policy.suppressVectorIndexBuild = suppressVectorIndexBuild.value_or(defaultSuppress);

    return policy;
}

TuningConfig ConfigResolver::applyRuntimeTuning(const ConfigSections& sections,
                                                TuningConfig tuningConfig) {
    [[maybe_unused]] TuneAdvisor::ConfiguredOverrideUpdate configuredOverrideUpdate;

    // A fresh unresolved typed snapshot clears only the overrides owned by this resolver so a
    // prior configured generation cannot leak into a new lifecycle or replacement reload.
    if (!tuningConfig.tuneAdvisorOverridesResolved) {
        TuneAdvisor::resetConfiguredOverrides();
        tuningConfig.tuneAdvisorOverridesResolved = true;
    }

    std::string lookupBuf;
    lookupBuf.reserve(64);
    const auto findSection = [&](std::string_view name) -> const ConfigSection* {
        lookupBuf.assign(name);
        auto it = sections.find(lookupBuf);
        return it == sections.end() ? nullptr : &it->second;
    };
    const auto noteSource = [&](std::string_view sectionName, std::string_view key) {
        std::string qualified;
        qualified.reserve(sectionName.size() + 1 + key.size());
        qualified.append(sectionName).push_back('.');
        qualified.append(key);
        std::string source;
        source.reserve(7 + qualified.size());
        source.append("config:").append(qualified);
        tuningConfig.provenance.insert_or_assign(std::move(qualified), std::move(source));
    };
    const auto findValue = [&](const ConfigSection* section,
                               std::string_view key) -> const std::string* {
        if (!section) {
            return nullptr;
        }
        lookupBuf.assign(key);
        auto it = section->find(lookupBuf);
        return it == section->end() ? nullptr : &it->second;
    };
    const auto parseUnsigned = [&](const ConfigSection* section, std::string_view sectionName,
                                   std::string_view key) -> std::optional<std::uint64_t> {
        const auto* raw = findValue(section, key);
        if (!raw) {
            return std::nullopt;
        }
        auto value = parseUnsignedIntegral<std::uint64_t>(*raw);
        if (!value) {
            spdlog::warn("Config: failed to parse {}.{} as unsigned integer", sectionName, key);
        }
        return value;
    };
    const auto parseUint32 = [&](const ConfigSection* section, std::string_view sectionName,
                                 std::string_view key) -> std::optional<std::uint32_t> {
        const auto* raw = findValue(section, key);
        if (!raw) {
            return std::nullopt;
        }
        auto value = parseUnsignedIntegral<std::uint32_t>(*raw);
        if (!value) {
            spdlog::warn("Config: failed to parse {}.{} as uint32", sectionName, key);
        }
        return value;
    };
    const auto parseSize = [&](const ConfigSection* section, std::string_view sectionName,
                               std::string_view key) -> std::optional<std::size_t> {
        const auto* raw = findValue(section, key);
        if (!raw) {
            return std::nullopt;
        }
        auto value = parseUnsignedIntegral<std::size_t>(*raw);
        if (!value) {
            spdlog::warn("Config: failed to parse {}.{} as size", sectionName, key);
        }
        return value;
    };
    const auto parseSigned = [&](const ConfigSection* section, std::string_view sectionName,
                                 std::string_view key) -> std::optional<int> {
        const auto* raw = findValue(section, key);
        if (!raw) {
            return std::nullopt;
        }
        auto value = parseSignedIntegral<int>(*raw);
        if (!value) {
            spdlog::warn("Config: failed to parse {}.{} as integer", sectionName, key);
        }
        return value;
    };
    const auto parseFloating = [&](const ConfigSection* section, std::string_view sectionName,
                                   std::string_view key) -> std::optional<double> {
        const auto* raw = findValue(section, key);
        if (!raw) {
            return std::nullopt;
        }
        auto value = parseDouble(*raw);
        if (!value) {
            spdlog::warn("Config: failed to parse {}.{} as floating-point", sectionName, key);
        }
        return value;
    };
    const auto parseBoolean = [&](const ConfigSection* section, std::string_view sectionName,
                                  std::string_view key) -> std::optional<bool> {
        const auto* raw = findValue(section, key);
        if (!raw) {
            return std::nullopt;
        }
        auto value = parseBoolValue(*raw);
        if (!value) {
            spdlog::warn("Config: failed to parse {}.{} as boolean", sectionName, key);
        }
        return value;
    };

    const auto* tuning = findSection("tuning");
    // Match the supported accessor/setter ranges, not merely the uint32 storage type.
    // Zero is auto for post-ingest threads and an explicit value for ONNX reservations.
    struct Uint32Range {
        std::string_view key;
        uint32_t minimum;
        uint32_t maximum;
    };
    static constexpr Uint32Range kUint32Ranges[] = {
        {"backpressure_read_pause_ms", 1, 1000},
        {"worker_poll_ms", 50, 2000},
        {"idle_shrink_hold_ms", 500, 60000},
        {"pool_cooldown_ms", 1, 60000},
        {"pool_ipc_min", 1, 1024},
        {"pool_ipc_max", 1, 4096},
        {"pool_io_min", 1, 1024},
        {"pool_io_max", 1, 4096},
        {"io_conn_per_thread", 1, 1024},
        {"post_ingest_threads", 0, 64},
        {"post_ingest_queue_max", 10, 1000000},
        {"post_ingest_pending_kg_max", 1, UINT32_MAX},
        {"list_inflight_limit", 1, 1024},
        {"list_admission_wait_ms", 1, 120000},
        {"grep_inflight_limit", 1, 1024},
        {"grep_admission_wait_ms", 1, 120000},
        {"conn_slots_min", 1, 1024},
        {"conn_slots_max", 64, 16384},
        {"conn_slots_step", 1, 128},
        {"onnx_max_concurrent", 1, 64},
        {"onnx_gliner_reserved", 0, 8},
        {"onnx_embed_reserved", 0, 8},
        {"onnx_reranker_reserved", 0, 8},
        {"onnx_sessions_per_model", 1, 32},
        {"indexing_workers_max", 1, UINT32_MAX},
        {"store_document_channel_capacity", 64, 1000000},
        {"work_coordinator_threads", 1, 512},
        {"embed_channel_capacity", 256, 65536},
    };
    const auto boundedUint32 = [&](std::string_view key) -> std::optional<uint32_t> {
        auto value = parseUint32(tuning, "tuning", key);
        if (!value)
            return std::nullopt;
        const auto range = std::find_if(std::begin(kUint32Ranges), std::end(kUint32Ranges),
                                        [key](const auto& item) { return item.key == key; });
        if (range == std::end(kUint32Ranges)) {
            spdlog::error("Config: tuning.{} has no supported range; ignoring", key);
            return std::nullopt;
        }
        if (*value < range->minimum || *value > range->maximum) {
            spdlog::warn("Config: tuning.{} must be within [{}, {}]; ignoring {}", key,
                         range->minimum, range->maximum, *value);
            return std::nullopt;
        }
        return value;
    };
    const auto applyUint32 = [&](std::string_view key, auto setter) {
        if (auto value = boundedUint32(key)) {
            setter(*value);
            noteSource("tuning", key);
        }
    };
    // Validate the proposed pair before changing either override or its provenance.
    // Missing endpoints retain the resolved baseline, including compatibility overlays.
    const auto applyPair = [&](std::string_view minKey, std::string_view maxKey, auto getMin,
                               auto getMax, auto setMin, auto setMax) {
        const auto minimum = boundedUint32(minKey);
        const auto maximum = boundedUint32(maxKey);
        if (!minimum && !maximum)
            return;
        if (minimum.value_or(getMin()) > maximum.value_or(getMax())) {
            spdlog::warn("Config: tuning.{} exceeds tuning.{}; ignoring pair", minKey, maxKey);
            return;
        }
        if (minimum) {
            setMin(*minimum);
            noteSource("tuning", minKey);
        }
        if (maximum) {
            setMax(*maximum);
            noteSource("tuning", maxKey);
        }
    };
    applyUint32("backpressure_read_pause_ms", &TuneAdvisor::setBackpressureReadPauseMs);
    applyUint32("worker_poll_ms", &TuneAdvisor::setWorkerPollMs);
    if (auto value = parseFloating(tuning, "tuning", "idle_cpu_pct")) {
        TuneAdvisor::setIdleCpuThresholdPercent(*value);
    }
    if (auto value = parseUnsigned(tuning, "tuning", "idle_mux_low_bytes")) {
        TuneAdvisor::setIdleMuxLowBytes(*value);
    }
    applyUint32("idle_shrink_hold_ms", &TuneAdvisor::setIdleShrinkHoldMs);
    applyUint32("pool_cooldown_ms", &TuneAdvisor::setPoolCooldownMs);
    if (auto value = parseSigned(tuning, "tuning", "pool_scale_step")) {
        TuneAdvisor::setPoolScaleStep(*value);
    }
    applyPair("pool_ipc_min", "pool_ipc_max", &TuneAdvisor::poolMinSizeIpc,
              &TuneAdvisor::poolMaxSizeIpc, &TuneAdvisor::setPoolMinSizeIpc,
              &TuneAdvisor::setPoolMaxSizeIpc);
    applyPair("pool_io_min", "pool_io_max", &TuneAdvisor::poolMinSizeIpcIo,
              &TuneAdvisor::poolMaxSizeIpcIo, &TuneAdvisor::setPoolMinSizeIpcIo,
              &TuneAdvisor::setPoolMaxSizeIpcIo);
    applyUint32("io_conn_per_thread", &TuneAdvisor::setIoConnPerThread);
    applyUint32("post_ingest_threads", &TuneAdvisor::setPostIngestThreads);
    applyUint32("post_ingest_queue_max", &TuneAdvisor::setPostIngestQueueMax);
    applyUint32("post_ingest_pending_kg_max", &TuneAdvisor::setPostIngestPendingKgMax);
    applyUint32("list_inflight_limit", &TuneAdvisor::setListInflightLimit);
    applyUint32("list_admission_wait_ms", &TuneAdvisor::setListAdmissionWaitMs);
    applyUint32("grep_inflight_limit", &TuneAdvisor::setGrepInflightLimit);
    applyUint32("grep_admission_wait_ms", &TuneAdvisor::setGrepAdmissionWaitMs);
    // Typed keys for setters that were previously reachable only through YAMS_* overlays.
    applyPair("conn_slots_min", "conn_slots_max", &TuneAdvisor::connectionSlotsMin,
              &TuneAdvisor::connectionSlotsMax, &TuneAdvisor::setConnectionSlotsMin,
              &TuneAdvisor::setConnectionSlotsMax);
    applyUint32("conn_slots_step", &TuneAdvisor::setConnectionSlotsScaleStep);
    // The setters below silently keep the default outside their ranges; check here so a
    // rejected value is reported and never recorded as config provenance.
    if (auto value = parseFloating(tuning, "tuning", "cpu_high_pct")) {
        if (*value < 10.0 || *value > 100.0) {
            spdlog::warn("Config: tuning.cpu_high_pct must be within [10, 100]; ignoring {}",
                         *value);
        } else {
            TuneAdvisor::setCpuHighThresholdPercent(*value);
            noteSource("tuning", "cpu_high_pct");
        }
    }
    applyUint32("onnx_max_concurrent", &TuneAdvisor::setOnnxMaxConcurrent);
    applyUint32("onnx_gliner_reserved", &TuneAdvisor::setOnnxGlinerReserved);
    applyUint32("onnx_embed_reserved", &TuneAdvisor::setOnnxEmbedReserved);
    applyUint32("onnx_reranker_reserved", &TuneAdvisor::setOnnxRerankerReserved);
    applyUint32("onnx_sessions_per_model", &TuneAdvisor::setOnnxSessionsPerModel);
    if (auto value = parseFloating(tuning, "tuning", "model_evict_warning_threshold")) {
        if (*value <= 0.0 || *value >= 1.0) {
            spdlog::warn(
                "Config: tuning.model_evict_warning_threshold must be within (0, 1); ignoring {}",
                *value);
        } else {
            TuneAdvisor::setModelEvictWarningThreshold(*value);
            noteSource("tuning", "model_evict_warning_threshold");
        }
    }
    if (auto value = parseFloating(tuning, "tuning", "model_evict_critical_threshold")) {
        if (*value <= 0.0 || *value >= 1.0) {
            spdlog::warn(
                "Config: tuning.model_evict_critical_threshold must be within (0, 1); ignoring {}",
                *value);
        } else {
            TuneAdvisor::setModelEvictCriticalThreshold(*value);
            noteSource("tuning", "model_evict_critical_threshold");
        }
    }
    if (auto value = parseFloating(tuning, "tuning", "model_evict_emergency_threshold")) {
        if (*value <= 0.0 || *value >= 1.0) {
            spdlog::warn(
                "Config: tuning.model_evict_emergency_threshold must be within (0, 1); ignoring {}",
                *value);
        } else {
            TuneAdvisor::setModelEvictEmergencyThreshold(*value);
            noteSource("tuning", "model_evict_emergency_threshold");
        }
    }
    applyUint32("indexing_workers_max", &TuneAdvisor::setMaxIngestWorkers);
    applyUint32("store_document_channel_capacity", &TuneAdvisor::setStoreDocumentChannelCapacity);
    applyUint32("work_coordinator_threads", &TuneAdvisor::setWorkCoordinatorThreads);
    applyUint32("embed_channel_capacity", &TuneAdvisor::setEmbedChannelCapacity);
    // 0 disables connection recycling and is a valid value here, unlike the uint32 knobs.
    if (auto value = parseUint32(tuning, "tuning", "connection_lifetime_s")) {
        if (*value > 86400) {
            spdlog::warn("Config: tuning.connection_lifetime_s must be at most 86400; ignoring {}",
                         *value);
        } else {
            TuneAdvisor::setConnectionLifetimeSeconds(*value);
            noteSource("tuning", "connection_lifetime_s");
        }
    }

    if (auto value = parseBoolean(tuning, "tuning", "use_internal_bus_for_repair")) {
        TuneAdvisor::setUseInternalBusForRepair(*value);
    }
    if (auto value = parseBoolean(tuning, "tuning", "use_internal_bus_for_post_ingest")) {
        TuneAdvisor::setUseInternalBusForPostIngest(*value);
    }
    if (const auto* rawProfile = findValue(tuning, "profile")) {
        std::string profile = *rawProfile;
        std::transform(profile.begin(), profile.end(), profile.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        if (profile == "efficient" || profile == "conservative") {
            TuneAdvisor::setTuningProfile(TuneAdvisor::Profile::Efficient);
        } else if (profile == "aggressive") {
            TuneAdvisor::setTuningProfile(TuneAdvisor::Profile::Aggressive);
        } else if (profile == "balanced") {
            TuneAdvisor::setTuningProfile(TuneAdvisor::Profile::Balanced);
        } else {
            spdlog::warn("Config: unknown tuning.profile '{}'", profile);
        }
    }

    const auto updateSize = [&](std::string_view key, std::size_t& field) {
        if (auto value = parseSize(tuning, "tuning", key)) {
            field = *value;
            noteSource("tuning", key);
        }
    };
    const auto updateUint32 = [&](std::string_view key, std::uint32_t& field) {
        if (auto value = parseUint32(tuning, "tuning", key)) {
            field = *value;
            noteSource("tuning", key);
        }
    };
    updateUint32("target_cpu_percent", tuningConfig.targetCpuPercent);
    updateSize("post_ingest_capacity", tuningConfig.postIngestCapacity);
    updateSize("post_ingest_threads_min", tuningConfig.postIngestThreadsMin);
    updateSize("post_ingest_threads_max", tuningConfig.postIngestThreadsMax);
    updateSize("admit_warn_threshold", tuningConfig.admitWarnThreshold);
    updateSize("admit_stop_threshold", tuningConfig.admitStopThreshold);
    updateUint32("control_interval_ms", tuningConfig.controlIntervalMs);
    updateUint32("hold_ms", tuningConfig.holdMs);

    const auto* ipc = findSection("tuning.ipc");
    if (auto value = parseUint32(ipc, "tuning.ipc", "timeout_ms")) {
        if (*value >= 500 && *value <= 600000) {
            TuneAdvisor::setIpcTimeoutMs(*value);
            noteSource("tuning.ipc", "timeout_ms");
        } else {
            spdlog::warn("Config: tuning.ipc.timeout_ms outside range 500..600000");
        }
    }
    if (auto value = parseUint32(ipc, "tuning.ipc", "stream_chunk_timeout_ms")) {
        if (*value >= 1000 && *value <= 600000) {
            TuneAdvisor::setStreamChunkTimeoutMs(*value);
            noteSource("tuning.ipc", "stream_chunk_timeout_ms");
        } else {
            spdlog::warn("Config: tuning.ipc.stream_chunk_timeout_ms outside range 1000..600000");
        }
    }

    const auto* resource = findSection("tuning.resource");
    if (auto value = parseBoolean(resource, "tuning.resource", "enabled")) {
        TuneAdvisor::setEnableResourceGovernor(*value);
        noteSource("tuning.resource", "enabled");
    }
    if (auto value = parseBoolean(resource, "tuning.resource", "admission_control")) {
        TuneAdvisor::setEnableAdmissionControl(*value);
        noteSource("tuning.resource", "admission_control");
    }
    if (auto value = parseUint32(resource, "tuning.resource", "warning_scale_percent")) {
        if (*value >= 10 && *value <= 100) {
            TuneAdvisor::setGovernorWarningScalePercent(*value);
            noteSource("tuning.resource", "warning_scale_percent");
        } else {
            spdlog::warn("Config: tuning.resource.warning_scale_percent outside range 10..100");
        }
    }
    if (auto value = parseUnsigned(resource, "tuning.resource", "memory_budget_bytes")) {
        constexpr std::uint64_t kMinimumMemoryBudget = 64ULL * 1024ULL * 1024ULL;
        if (*value >= kMinimumMemoryBudget) {
            TuneAdvisor::setMemoryBudgetBytes(*value);
            noteSource("tuning.resource", "memory_budget_bytes");
        } else {
            spdlog::warn("Config: tuning.resource.memory_budget_bytes below 64 MiB");
        }
    }
    const auto applyResourceThreshold = [&](std::string_view key, auto setter) {
        if (auto value = parseFloating(resource, "tuning.resource", key)) {
            if (*value >= 0.5 && *value <= 0.99) {
                setter(*value);
                noteSource("tuning.resource", key);
            } else {
                spdlog::warn("Config: tuning.resource.{} outside range 0.5..0.99", key);
            }
        }
    };
    applyResourceThreshold("memory_warning_threshold", &TuneAdvisor::setMemoryWarningThreshold);
    applyResourceThreshold("memory_critical_threshold", &TuneAdvisor::setMemoryCriticalThreshold);
    applyResourceThreshold("memory_emergency_threshold", &TuneAdvisor::setMemoryEmergencyThreshold);
    if (auto value = parseUint32(resource, "tuning.resource", "memory_hysteresis_ms")) {
        if (*value >= 10 && *value <= 10000) {
            TuneAdvisor::setMemoryHysteresisMs(*value);
            noteSource("tuning.resource", "memory_hysteresis_ms");
        } else {
            spdlog::warn("Config: tuning.resource.memory_hysteresis_ms outside range 10..10000");
        }
    }
    if (auto value = parseBoolean(resource, "tuning.resource", "host_pressure")) {
        TuneAdvisor::setHostPressureEnabled(*value);
        noteSource("tuning.resource", "host_pressure");
    }
    const auto applyHostThreshold = [&](std::string_view key, double minimum, double maximum,
                                        auto setter) {
        if (auto value = parseFloating(resource, "tuning.resource", key)) {
            if (*value >= minimum && *value <= maximum) {
                setter(*value);
                noteSource("tuning.resource", key);
            } else {
                spdlog::warn("Config: tuning.resource.{} outside range {}..{}; ignoring {}", key,
                             minimum, maximum, *value);
            }
        }
    };
    applyHostThreshold("host_cpu_pressure_pct", 1.0, 100.0, &TuneAdvisor::setHostCpuPressurePct);
    applyHostThreshold("host_io_pressure_pct", 1.0, 100.0, &TuneAdvisor::setHostIoPressurePct);
    applyHostThreshold("host_memory_pressure_pct", 1.0, 100.0,
                       &TuneAdvisor::setHostMemoryPressurePct);
    applyHostThreshold("host_load_per_cpu", 0.1, 64.0, &TuneAdvisor::setHostLoadPerCpu);
    // 0 is valid here: it turns background deferral off.
    if (auto value = parseUint32(resource, "tuning.resource", "background_max_deferral_s")) {
        if (*value <= 86400) {
            TuneAdvisor::setBackgroundMaxDeferralMs(*value * 1000u);
            noteSource("tuning.resource", "background_max_deferral_s");
        } else {
            spdlog::warn("Config: tuning.resource.background_max_deferral_s must be at most "
                         "86400; ignoring {}",
                         *value);
        }
    }
    if (auto value = parseUint32(resource, "tuning.resource", "cpu_hysteresis_ms")) {
        if (*value >= 10 && *value <= 10000) {
            TuneAdvisor::setCpuLevelHysteresisMs(*value);
            noteSource("tuning.resource", "cpu_hysteresis_ms");
        } else {
            spdlog::warn("Config: tuning.resource.cpu_hysteresis_ms outside range 10..10000");
        }
    }

    const auto* ingest = findSection("tuning.ingest");
    if (auto value = parseUnsigned(ingest, "tuning.ingest", "store_batch_size")) {
        constexpr std::uint64_t kMaximumStoreBatchSize = 256;
        if (*value >= 1 && *value <= kMaximumStoreBatchSize) {
            tuningConfig.ingestStoreBatchSize = static_cast<std::uint32_t>(*value);
        } else {
            spdlog::warn("Config: tuning.ingest.store_batch_size outside range 1..{}",
                         kMaximumStoreBatchSize);
        }
    }

    const auto* postIngest = findSection("tuning.post_ingest");
    if (auto value = parseUnsigned(postIngest, "tuning.post_ingest", "coalesce_ms")) {
        constexpr std::uint64_t kMaxCoalesceMs = 20;
        if (*value <= kMaxCoalesceMs) {
            tuningConfig.postIngestCoalesceMs = static_cast<std::uint32_t>(*value);
            noteSource("tuning.post_ingest", "coalesce_ms");
        } else {
            spdlog::warn("Config: tuning.post_ingest.coalesce_ms outside range 0..{}",
                         kMaxCoalesceMs);
        }
    }
    if (auto value = parseUint32(postIngest, "tuning.post_ingest", "rpc_queue_max")) {
        if (*value >= 10 && *value <= 1'000'000) {
            TuneAdvisor::setPostIngestRpcQueueMax(*value);
            noteSource("tuning.post_ingest", "rpc_queue_max");
        } else {
            spdlog::warn("Config: tuning.post_ingest.rpc_queue_max outside range 10..1000000");
        }
    }
    if (auto value = parseUint32(postIngest, "tuning.post_ingest", "rpc_max_per_batch")) {
        if (*value >= 1 && *value <= 1024) {
            TuneAdvisor::setPostIngestRpcMaxPerBatch(*value);
            noteSource("tuning.post_ingest", "rpc_max_per_batch");
        } else {
            spdlog::warn("Config: tuning.post_ingest.rpc_max_per_batch outside range 1..1024");
        }
    }
    const auto applyPostIngestCap = [&](std::string_view key, std::uint32_t minimum,
                                        std::uint32_t maximum, auto setter) {
        auto value = parseUnsigned(postIngest, "tuning.post_ingest", key);
        if (!value) {
            return;
        }
        if (*value < minimum || *value > maximum) {
            spdlog::warn("Config: tuning.post_ingest.{} outside range {}..{}", key, minimum,
                         maximum);
            return;
        }
        setter(static_cast<std::uint32_t>(*value));
        noteSource("tuning.post_ingest", key);
    };
    applyPostIngestCap("total_concurrent", 1, 256, &TuneAdvisor::setPostIngestTotalConcurrent);
    applyPostIngestCap("embed_concurrent", 1, 32, &TuneAdvisor::setPostEmbedConcurrent);
    applyPostIngestCap("extraction_concurrent", 1, 64, &TuneAdvisor::setPostExtractionConcurrent);
    applyPostIngestCap("kg_concurrent", 1, 64, &TuneAdvisor::setPostKgConcurrent);
    applyPostIngestCap("entity_concurrent", 1, 16, &TuneAdvisor::setPostEntityConcurrent);
    applyPostIngestCap("title_concurrent", 1, 16, &TuneAdvisor::setPostTitleConcurrent);
    applyPostIngestCap("batch_size", 1, 256, &TuneAdvisor::setPostIngestBatchSize);

    const auto* gradient = findSection("gradient_limiter");
    if (auto value = parseBoolean(gradient, "gradient_limiter", "enable")) {
        TuneAdvisor::setEnableGradientLimiters(*value);
    }
    if (auto value = parseFloating(gradient, "gradient_limiter", "smoothing_alpha")) {
        TuneAdvisor::setGradientSmoothingAlpha(*value);
    }
    if (auto value = parseFloating(gradient, "gradient_limiter", "long_window_alpha")) {
        TuneAdvisor::setGradientLongAlpha(*value);
    }
    if (auto value = parseUint32(gradient, "gradient_limiter", "warmup_samples")) {
        TuneAdvisor::setGradientWarmupSamples(*value);
    }
    if (auto value = parseFloating(gradient, "gradient_limiter", "tolerance")) {
        TuneAdvisor::setGradientTolerance(*value);
    }
    if (auto value = parseFloating(gradient, "gradient_limiter", "initial_limit")) {
        TuneAdvisor::setGradientInitialLimit(*value);
    }
    if (auto value = parseFloating(gradient, "gradient_limiter", "min_limit")) {
        TuneAdvisor::setGradientMinLimit(*value);
    }
    if (auto value = parseFloating(gradient, "gradient_limiter", "max_limit")) {
        TuneAdvisor::setGradientMaxLimit(*value);
    }

    return tuningConfig;
}

void ConfigResolver::applySearchMaintenance(const ConfigSections& sections, DaemonConfig& config) {
    const auto section = sections.find("search");
    if (section == sections.end()) {
        return;
    }
    const auto value = section->second.find("automatic_rebuilds");
    if (value == section->second.end()) {
        return;
    }
    const auto parsed = parseBoolValue(value->second);
    if (!parsed.has_value()) {
        spdlog::warn("Config: failed to parse search.automatic_rebuilds as boolean");
        return;
    }
    config.searchMaintenance.automaticRebuildsEnabled = parsed;
    config.searchMaintenance.automaticRebuildsSource = "config:search.automatic_rebuilds";
}

void ConfigResolver::applyEmbeddingProviderPolicy(const ConfigSections& sections,
                                                  bool pluginsDisabledByFlag,
                                                  DaemonConfig& config) {
    bool enableProvider = true;
    bool autoLoad = true;

    const auto readBool = [&sections](const char* sectionName, const char* key, bool& out) -> bool {
        const auto section = sections.find(sectionName);
        if (section == sections.end()) {
            return false;
        }
        const auto value = section->second.find(key);
        if (value == section->second.end()) {
            return false;
        }
        const auto parsed = parseBoolValue(value->second);
        if (!parsed.has_value()) {
            spdlog::warn("Config: failed to parse {}.{} as boolean; keeping {}", sectionName, key,
                         out);
            return false;
        }
        out = *parsed;
        return true;
    };

    readBool("daemon", "enable", enableProvider);
    readBool("daemon", "auto_load_plugins", autoLoad);

    bool embeddingsEnabled = true;
    if (readBool("embeddings", "enable", embeddingsEnabled) && !embeddingsEnabled) {
        // Embeddings are off: no provider, and no plugin scan to slow startup.
        spdlog::info("Embeddings disabled in config ([embeddings].enable=false); disabling model "
                     "provider and plugin auto-loading");
        enableProvider = false;
        autoLoad = false;
    }

    if (pluginsDisabledByFlag) {
        autoLoad = false;
    }

    config.enableModelProvider = enableProvider;
    config.autoLoadPlugins = autoLoad;
}

bool ConfigResolver::applyStorageDiskPressure(const ConfigSections& sections,
                                              DaemonConfig& config) {
    const auto section = sections.find("storage.disk_pressure");
    if (section == sections.end()) {
        return true;
    }
    for (const auto& [key, value] : section->second) {
        (void)value;
        if (key != "warning_free_percent" && key != "minimum_write_admission_bytes" &&
            key != "emergency_reserve_bytes") {
            spdlog::warn("Config: unknown storage.disk_pressure key '{}'", key);
            return false;
        }
    }

    auto policy = config.diskPressure;
    if (const auto it = section->second.find("warning_free_percent"); it != section->second.end()) {
        const auto parsed = parseDouble(it->second);
        if (!parsed) {
            spdlog::warn("Config: storage.disk_pressure.warning_free_percent must be numeric");
            return false;
        }
        policy.warningFreePercent = *parsed;
    }
    if (const auto it = section->second.find("minimum_write_admission_bytes");
        it != section->second.end()) {
        const auto parsed = parseUnsignedIntegral<std::uint64_t>(it->second);
        if (!parsed) {
            spdlog::warn(
                "Config: storage.disk_pressure.minimum_write_admission_bytes must be unsigned");
            return false;
        }
        policy.minimumWriteAdmissionBytes = *parsed;
    }
    if (const auto it = section->second.find("emergency_reserve_bytes");
        it != section->second.end()) {
        const auto parsed = parseUnsignedIntegral<std::uint64_t>(it->second);
        if (!parsed) {
            spdlog::warn("Config: storage.disk_pressure.emergency_reserve_bytes must be unsigned");
            return false;
        }
        policy.emergencyReserveBytes = *parsed;
    }

    if (const auto valid = policy.validate(); !valid) {
        spdlog::warn("Config: invalid storage.disk_pressure policy: {}", valid.error().message);
        return false;
    }
    config.diskPressure = policy;
    return true;
}

bool ConfigResolver::applyStoragePacked(const ConfigSections& sections, DaemonConfig& config) {
    const auto section = sections.find("storage");
    if (section == sections.end()) {
        return true;
    }

    auto policy = config.packedStorage;
    if (const auto it = section->second.find("packed_enabled"); it != section->second.end()) {
        const auto parsed = parseBoolValue(it->second);
        if (!parsed) {
            spdlog::warn("Config: storage.packed_enabled must be boolean");
            return false;
        }
        policy.enabled = *parsed;
    }
    if (const auto it = section->second.find("pack_max_object_bytes");
        it != section->second.end()) {
        const auto parsed = parseUnsignedIntegral<std::size_t>(it->second);
        if (!parsed || *parsed == 0) {
            spdlog::warn("Config: storage.pack_max_object_bytes must be a positive integer");
            return false;
        }
        policy.maxObjectBytes = *parsed;
    }
    if (const auto it = section->second.find("pack_segment_bytes"); it != section->second.end()) {
        const auto parsed = parseUnsignedIntegral<std::uint64_t>(it->second);
        if (!parsed || *parsed == 0) {
            spdlog::warn("Config: storage.pack_segment_bytes must be a positive integer");
            return false;
        }
        policy.segmentBytes = *parsed;
    }
    if (policy.enabled && policy.segmentBytes < policy.maxObjectBytes) {
        spdlog::warn("Config: storage.pack_segment_bytes ({}) must be >= "
                     "storage.pack_max_object_bytes ({})",
                     policy.segmentBytes, policy.maxObjectBytes);
        return false;
    }
    config.packedStorage = policy;
    return true;
}

void ConfigResolver::resolveStoragePackedPolicy(DaemonConfig& config) {
    if (config.packedStorage.enabled || config.configFilePath.empty()) {
        return;
    }
    std::error_code ec;
    if (!std::filesystem::exists(config.configFilePath, ec) || ec) {
        return;
    }
    const auto flat = yams::config::parse_simple_toml(config.configFilePath);
    ConfigSections sections;
    constexpr std::string_view kPrefix = "storage.";
    for (const auto& [key, val] : flat) {
        if (key.size() > kPrefix.size() && key.compare(0, kPrefix.size(), kPrefix) == 0) {
            sections["storage"][key.substr(kPrefix.size())] = val;
        }
    }
    if (sections.find("storage") == sections.end()) {
        return;
    }
    (void)applyStoragePacked(sections, config);
}

void ConfigResolver::applyDaemonMaintenance(const ConfigSections& sections, DaemonConfig& config) {
    const auto section = sections.find("daemon.maintenance");
    if (section == sections.end()) {
        return;
    }
    if (const auto it = section->second.find("vector_vacuum_interval_hours");
        it != section->second.end()) {
        if (const auto parsed = parseUnsignedIntegral<std::uint32_t>(it->second)) {
            config.maintenance.vectorVacuumInterval = std::chrono::hours{*parsed};
        } else {
            spdlog::warn("Config: daemon.maintenance.vector_vacuum_interval_hours must be an "
                         "unsigned integer; keeping {}h",
                         config.maintenance.vectorVacuumInterval.count());
        }
    }
    if (const auto it = section->second.find("session_expiry_days"); it != section->second.end()) {
        if (const auto parsed = parseUnsignedIntegral<std::uint32_t>(it->second)) {
            config.maintenance.sessionExpiry = std::chrono::days{*parsed};
        } else {
            spdlog::warn("Config: daemon.maintenance.session_expiry_days must be an unsigned "
                         "integer; keeping {}",
                         config.maintenance.sessionExpiry.count());
        }
    }
    if (const auto it = section->second.find("path_tree_repair_interval_hours");
        it != section->second.end()) {
        // A year is long enough to mean "rarely" and keeps `now + interval` far from
        // steady_clock overflow.
        constexpr std::uint32_t kMaxPathTreeRepairIntervalHours = 24 * 365;
        if (const auto parsed = parseUnsignedIntegral<std::uint32_t>(it->second)) {
            if (*parsed > kMaxPathTreeRepairIntervalHours) {
                spdlog::warn("Config: daemon.maintenance.path_tree_repair_interval_hours {} "
                             "exceeds {}; using {}",
                             *parsed, kMaxPathTreeRepairIntervalHours,
                             kMaxPathTreeRepairIntervalHours);
            }
            config.maintenance.pathTreeRepairInterval =
                std::chrono::hours{std::min(*parsed, kMaxPathTreeRepairIntervalHours)};
        } else {
            spdlog::warn("Config: daemon.maintenance.path_tree_repair_interval_hours must be an "
                         "unsigned integer; keeping {}h",
                         config.maintenance.pathTreeRepairInterval.count());
        }
    }
    if (const auto it = section->second.find("path_tree_repair_batch");
        it != section->second.end()) {
        // One batch runs per repair-loop tick, so a large batch holds the loop (and the
        // metadata write path) for longer; cap it well below "the whole table".
        constexpr std::size_t kMaxPathTreeRepairBatch = 10000;
        const auto parsed = parseUnsignedIntegral<std::uint32_t>(it->second);
        if (parsed && *parsed > 0 && *parsed <= kMaxPathTreeRepairBatch) {
            config.maintenance.pathTreeRepairBatch = *parsed;
        } else {
            spdlog::warn("Config: daemon.maintenance.path_tree_repair_batch must be in [1, {}]; "
                         "keeping {}",
                         kMaxPathTreeRepairBatch, config.maintenance.pathTreeRepairBatch);
        }
    }
}

bool ConfigResolver::applyMemorySync(const ConfigSections& sections, DaemonConfig& config) {
    const auto section = sections.find("memory_sync");
    if (section == sections.end()) {
        return true;
    }

    auto policy = config.memorySync;
    if (const auto it = section->second.find("corpus_scope"); it != section->second.end()) {
        policy.corpusScope = yams::memory_sync::parseCorpusScope(it->second);
        if (policy.corpusScope == yams::memory_sync::CorpusScope::Invalid) {
            spdlog::warn("Config: memory_sync.corpus_scope must be personal or shared");
            config.memorySync.enabled = false;
            return false;
        }
    }
    const bool transportSpecified = section->second.contains("transport");
    if (const auto it = section->second.find("enabled"); it != section->second.end()) {
        const auto enabled = parseBoolValue(it->second);
        if (!enabled) {
            spdlog::warn("Config: invalid memory_sync; enabled must be a boolean");
            config.memorySync.enabled = false;
            return false;
        }
        policy.enabled = *enabled;
    }
    if (const auto it = section->second.find("node_id"); it != section->second.end()) {
        policy.nodeId = it->second;
    }
    if (const auto it = section->second.find("corpus_id"); it != section->second.end()) {
        policy.corpusId = it->second;
    }
    if (const auto it = section->second.find("corpus_epoch"); it != section->second.end()) {
        const auto epoch = parseUnsignedIntegral<std::uint64_t>(it->second);
        if (!epoch || *epoch == 0) {
            spdlog::warn("Config: invalid memory_sync; corpus_epoch must be positive");
            config.memorySync.enabled = false;
            return false;
        }
        policy.corpusEpoch = *epoch;
    }
    if (const auto it = section->second.find("transport"); it != section->second.end()) {
        policy.transport = it->second;
    }
    if (const auto it = section->second.find("listen"); it != section->second.end()) {
        policy.listen = it->second;
    }
    if (const auto it = section->second.find("identity_key"); it != section->second.end()) {
        policy.identityKeyPath = it->second;
    }
    if (const auto it = section->second.find("allow_first_contact"); it != section->second.end()) {
        const auto allow = parseBoolValue(it->second);
        if (!allow) {
            spdlog::warn("Config: invalid memory_sync; allow_first_contact must be a boolean");
            config.memorySync.enabled = false;
            return false;
        }
        policy.allowFirstContact = *allow;
    }
    if (const auto it = section->second.find("max_peers"); it != section->second.end()) {
        const auto maxPeers = parseUnsignedIntegral<std::size_t>(it->second);
        if (!maxPeers || *maxPeers == 0) {
            spdlog::warn("Config: invalid memory_sync; max_peers must be greater than zero");
            config.memorySync.enabled = false;
            return false;
        }
        policy.maxPeers = *maxPeers;
    }
    if (const auto it = section->second.find("backend"); it != section->second.end()) {
        policy.backend = it->second;
    }
    if (const auto it = section->second.find("path"); it != section->second.end()) {
        policy.path = it->second;
    }
    if (!transportSpecified &&
        (section->second.contains("backend") || section->second.contains("path"))) {
        policy.transport = "shared-store";
    }
    if (const auto it = section->second.find("mode"); it != section->second.end()) {
        policy.mode = it->second;
    }
    if (const auto it = section->second.find("session_id"); it != section->second.end()) {
        policy.sessionId = it->second;
    }
    if (const auto it = section->second.find("writer_auth_required"); it != section->second.end()) {
        const auto required = parseBoolValue(it->second);
        if (!required) {
            spdlog::warn("Config: invalid memory_sync; writer_auth_required must be a boolean");
            config.memorySync.enabled = false;
            return false;
        }
        // pi-lens-ignore: clang:no_member -- daemon policy field is defined in daemon.h.
        policy.writerAuthRequired = *required;
    }
    if (const auto it = section->second.find("writer_auth_manifest"); it != section->second.end()) {
        // pi-lens-ignore: clang:no_member -- daemon policy field is defined in daemon.h.
        policy.writerAuthManifestPath = it->second;
    }
    auto parseTagList = [](std::string_view raw) -> std::optional<std::vector<std::string>> {
        auto trimWs = [](std::string_view sv) -> std::string_view {
            while (!sv.empty() && std::isspace(static_cast<unsigned char>(sv.front()))) {
                sv.remove_prefix(1);
            }
            while (!sv.empty() && std::isspace(static_cast<unsigned char>(sv.back()))) {
                sv.remove_suffix(1);
            }
            return sv;
        };
        std::string_view view = trimWs(raw);
        if (view.empty()) {
            return std::vector<std::string>{};
        }
        if (view.front() == '[') {
            if (view.size() < 2 || view.back() != ']') {
                return std::nullopt;
            }
            view = trimWs(view.substr(1, view.size() - 2));
            if (view.empty()) {
                return std::vector<std::string>{};
            }
        }
        auto parseItem = [&](std::string_view item, std::string& out) -> bool {
            item = trimWs(item);
            if (item.empty()) {
                return true;
            }
            const char first = item.front();
            if (first == '"' || first == '\'') {
                if (item.size() < 2 || item.back() != first) {
                    return false;
                }
                out.clear();
                for (std::size_t i = 1; i + 1 < item.size(); ++i) {
                    const char c = item[i];
                    if (first == '"' && c == '\\') {
                        if (i + 1 >= item.size() - 1) {
                            return false;
                        }
                        const char next = item[++i];
                        switch (next) {
                            case 'n':
                                out.push_back('\n');
                                break;
                            case 't':
                                out.push_back('\t');
                                break;
                            case 'r':
                                out.push_back('\r');
                                break;
                            default:
                                out.push_back(next);
                                break;
                        }
                    } else if (c == first) {
                        return false;
                    } else {
                        out.push_back(c);
                    }
                }
                auto trimmed = std::string(trimWs(out));
                out = std::move(trimmed);
                return true;
            }
            if (item.find_first_of("\"'") != std::string_view::npos) {
                return false;
            }
            out.assign(item);
            return true;
        };
        std::vector<std::string> out;
        std::size_t start = 0;
        bool inQuote = false;
        char quote = '\0';
        bool escape = false;
        for (std::size_t i = 0; i <= view.size(); ++i) {
            const char c = i < view.size() ? view[i] : ',';
            if (escape) {
                escape = false;
                continue;
            }
            if (inQuote) {
                if (quote == '"' && c == '\\') {
                    escape = true;
                } else if (c == quote) {
                    inQuote = false;
                }
                continue;
            }
            if (c == '"' || c == '\'') {
                inQuote = true;
                quote = c;
                continue;
            }
            if (c == ',') {
                const auto token = trimWs(view.substr(start, i - start));
                start = i + 1;
                if (token.empty()) {
                    continue;
                }
                std::string value;
                if (!parseItem(token, value)) {
                    return std::nullopt;
                }
                if (!value.empty() && std::ranges::find(out, value) == out.end()) {
                    out.push_back(std::move(value));
                }
            }
        }
        if (inQuote) {
            return std::nullopt;
        }
        return out;
    };
    if (const auto it = section->second.find("publish_tags"); it != section->second.end()) {
        auto parsed = parseTagList(it->second);
        if (!parsed) {
            spdlog::warn("Config: invalid memory_sync; publish_tags must be a valid tag list");
            config.memorySync.enabled = false;
            return false;
        }
        policy.publishTags = std::move(*parsed);
        policy.publishTagsConfigured = true;
    }
    if (const auto it = section->second.find("query_tags"); it != section->second.end()) {
        auto parsed = parseTagList(it->second);
        if (!parsed) {
            spdlog::warn("Config: invalid memory_sync; query_tags must be a valid tag list");
            config.memorySync.enabled = false;
            return false;
        }
        policy.queryTags = std::move(*parsed);
        policy.queryTagsConfigured = true;
    }
    if (const auto it = section->second.find("temporary_session_ttl_ms");
        it != section->second.end()) {
        const auto ttl = parseUnsignedIntegral<std::uint32_t>(it->second);
        if (!ttl) {
            spdlog::warn("Config: invalid memory_sync; temporary_session_ttl_ms must be unsigned");
            config.memorySync.enabled = false;
            return false;
        }
        // pi-lens-ignore: clang:no_member
        policy.temporarySessionTtlMs = *ttl;
    }
    if (const auto it = section->second.find("allow_legacy_unbound"); it != section->second.end()) {
        const auto allowLegacy = parseBoolValue(it->second);
        if (!allowLegacy) {
            spdlog::warn("Config: invalid memory_sync; allow_legacy_unbound must be a boolean");
            config.memorySync.enabled = false;
            return false;
        }
        if (*allowLegacy) {
            if (policy.mode != "persistent") {
                spdlog::warn(
                    "Config: invalid memory_sync; allow_legacy_unbound requires persistent mode");
                config.memorySync.enabled = false;
                return false;
            }
            policy.mode = "persistent-migration";
        }
    }
    if (const auto it = section->second.find("sync_interval_ms"); it != section->second.end()) {
        const auto interval = parseUnsignedIntegral<std::uint32_t>(it->second);
        if (!interval || *interval == 0) {
            spdlog::warn("Config: invalid memory_sync; sync_interval_ms must be greater than zero");
            config.memorySync.enabled = false;
            return false;
        }
        // Direct transport reuses sync_interval_ms as the reconnect interval, which
        // P2pManager::create bounds to p2p::kP2pMaxReconnectInterval (5 minutes). Reject here so a
        // large value fails config resolution instead of aborting daemon startup later.
        if (policy.transport == "direct" && *interval > 5 * 60 * 1000) {
            spdlog::warn("Config: invalid memory_sync; sync_interval_ms exceeds the 5-minute "
                         "direct reconnect ceiling");
            config.memorySync.enabled = false;
            return false;
        }
        policy.syncIntervalMs = *interval;
    }
    const auto applyLimit = [&](std::string_view key, std::size_t& target) {
        const auto it = section->second.find(std::string(key));
        if (it == section->second.end()) {
            return true;
        }
        const auto parsed = parseUnsignedIntegral<std::size_t>(it->second);
        if (!parsed || *parsed == 0) {
            spdlog::warn("Config: disabling memory_sync; {} must be greater than zero", key);
            return false;
        }
        target = *parsed;
        return true;
    };
    if (!applyLimit("max_index_objects_per_sync", policy.limits.maxIndexObjectsPerSync) ||
        !applyLimit("max_envelope_bytes", policy.limits.maxEnvelopeBytes) ||
        !applyLimit("max_value_bytes", policy.limits.maxValueBytes) ||
        !applyLimit("max_merged_keys", policy.limits.maxMergedKeys) ||
        !applyLimit("max_cache_bytes", policy.limits.maxCacheBytes) ||
        !applyLimit("max_tracked_identities", policy.limits.maxTrackedIdentities) ||
        !applyLimit("max_scan_bytes", policy.limits.maxScanBytes) ||
        !applyLimit("max_scan_bytes_ceiling", policy.limits.maxScanBytesCeiling)) {
        config.memorySync.enabled = false;
        return false;
    }

    if (!policy.enabled) {
        config.memorySync = std::move(policy);
        return true;
    }
    if (policy.corpusScope != yams::memory_sync::CorpusScope::Shared) {
        spdlog::warn("Config: replication requires memory_sync.corpus_scope=shared; keep "
                     "personal memory in a separate data directory");
        policy.enabled = false;
        config.memorySync = std::move(policy);
        return false;
    }
    if (policy.transport != "direct" && policy.transport != "shared-store") {
        spdlog::warn("Config: disabling invalid memory_sync.transport '{}'", policy.transport);
        policy.enabled = false;
    } else if (!yams::memory_sync::isCanonicalWriterUuid(policy.nodeId)) {
        spdlog::warn("Config: disabling memory_sync; node_id must be a canonical UUID");
        policy.enabled = false;
    } else if (!yams::memory_sync::isCanonicalCorpusId(policy.corpusId) ||
               policy.corpusEpoch == 0) {
        spdlog::warn("Config: disabling memory_sync; corpus_id and corpus_epoch are required");
        policy.enabled = false;
    } else if (policy.transport == "direct") {
        if (policy.mode != "persistent") {
            spdlog::warn("Config: disabling direct memory_sync; mode must be persistent");
            policy.enabled = false;
        } else if (policy.listen.empty()) {
            spdlog::warn("Config: disabling direct memory_sync with empty listen address");
            policy.enabled = false;
        } else if (!policy.writerAuthRequired || policy.writerAuthManifestPath.empty()) {
            spdlog::warn("Config: disabling direct memory_sync; writer_auth_required=true and "
                         "writer_auth_manifest are required for authenticated cold bootstrap");
            policy.enabled = false;
        }
    } else if (policy.writerAuthRequired && policy.mode == "persistent-migration") {
        spdlog::warn("Config: disabling memory_sync; legacy migration cannot run with writer "
                     "authentication");
        policy.enabled = false;
    } else if (policy.mode != "persistent" && policy.mode != "persistent-migration" &&
               policy.mode != "temporary") {
        spdlog::warn(
            "Config: disabling memory_sync; mode must be persistent, persistent-migration, or "
            "temporary");
        policy.enabled = false;
    } else if (policy.mode == "temporary" &&
               !yams::memory_sync::isCanonicalSessionId(policy.sessionId)) {
        spdlog::warn("Config: disabling temporary memory_sync; session_id is required");
        policy.enabled = false;
    } else if (policy.mode == "temporary" && policy.temporarySessionTtlMs != 0 &&
               policy.temporarySessionTtlMs < policy.syncIntervalMs * 3ULL) {
        spdlog::warn("Config: disabling temporary memory_sync; temporary_session_ttl_ms must be "
                     "at least three sync intervals");
        policy.enabled = false;
    } else if (policy.backend != "filesystem" && policy.backend != "s3") {
        spdlog::warn("Config: disabling invalid memory_sync.backend '{}'", policy.backend);
        policy.enabled = false;
    } else if (policy.path.empty()) {
        spdlog::warn("Config: disabling shared-store memory_sync with empty path");
        policy.enabled = false;
    }
    const bool valid = policy.enabled;
    config.memorySync = std::move(policy);
    return valid;
}

ConfigResolver::PostIngestCaps ConfigResolver::resolvePostIngestCaps() {
    PostIngestCaps caps;

    try {
        const auto configPath = resolveDefaultConfigPath();
        if (configPath.empty()) {
            return caps;
        }
        const auto valuesPtr = yams::config::parse_simple_toml_cached(configPath);
        const auto& values = *valuesPtr;
        const auto parseBounded = [](std::string_view raw, std::uint32_t minimum,
                                     std::uint32_t maximum) -> std::optional<std::uint32_t> {
            const auto parsed = parseUnsignedIntegral<std::uint32_t>(raw);
            if (!parsed || *parsed < minimum || *parsed > maximum) {
                return std::nullopt;
            }
            return parsed;
        };

        if (const auto it = values.find("tuning.post_ingest.total_concurrent");
            it != values.end()) {
            caps.totalConcurrent = parseBounded(it->second, 1, 256);
        }
        if (const auto it = values.find("tuning.post_ingest.embed_concurrent");
            it != values.end()) {
            caps.embedConcurrent = parseBounded(it->second, 1, 32);
        }
        if (const auto it = values.find("tuning.post_ingest.extraction_concurrent");
            it != values.end()) {
            caps.extractionConcurrent = parseBounded(it->second, 1, 64);
        }
        if (const auto it = values.find("tuning.post_ingest.kg_concurrent"); it != values.end()) {
            caps.kgConcurrent = parseBounded(it->second, 1, 64);
        }
        if (const auto it = values.find("tuning.post_ingest.entity_concurrent");
            it != values.end()) {
            caps.entityConcurrent = parseBounded(it->second, 1, 16);
        }
        if (const auto it = values.find("tuning.post_ingest.title_concurrent");
            it != values.end()) {
            caps.titleConcurrent = parseBounded(it->second, 1, 16);
        }
        if (const auto it = values.find("tuning.post_ingest.batch_size"); it != values.end()) {
            caps.batchSize = parseBounded(it->second, 1, 256);
        }
    } catch (const std::exception& error) {
        spdlog::debug("Error reading config for post-ingest caps: {}", error.what());
    }

    return caps;
}

ConfigResolver::WriteCoordinatorTuning ConfigResolver::resolveWriteCoordinatorTuning() {
    WriteCoordinatorTuning tuning;

    try {
        namespace fs = std::filesystem;
        fs::path cfgPath = resolveDefaultConfigPath();
        if (cfgPath.empty()) {
            return tuning;
        }

        const auto kvPtr = yams::config::parse_simple_toml_cached(cfgPath);
        const auto& kv = *kvPtr;

        if (auto it = kv.find("tuning.write_coordinator.kg_dedup_enabled"); it != kv.end()) {
            tuning.kgDedupEnabled = parseBoolValue(it->second);
        }
        if (auto it = kv.find("tuning.write_coordinator.kg_dedup_max_edges"); it != kv.end()) {
            try {
                auto raw = static_cast<std::uint32_t>(std::stoul(it->second));
                if (raw >= 1000 && raw <= 1000000) {
                    tuning.kgDedupMaxEdges = raw;
                }
            } catch (const std::exception& error) {
                spdlog::debug("Invalid tuning.write_coordinator.kg_dedup_max_edges: {}",
                              error.what());
            }
        }
    } catch (const std::exception& e) {
        spdlog::debug("Error reading config for write-coordinator tuning: {}", e.what());
    }

    return tuning;
}

std::string ConfigResolver::resolveRerankerModel(const DaemonConfig& config) {
    if (const auto configured = yams::config::getenv_nonempty("YAMS_RERANKER_MODEL")) {
        return *configured;
    }

    try {
        const auto configPath =
            !config.configFilePath.empty() ? config.configFilePath : resolveDefaultConfigPath();
        const auto valuesPtr = yams::config::parse_simple_toml_cached(configPath);
        const auto& values = *valuesPtr;
        if (const auto it = values.find("search.reranker_model");
            it != values.end() && !it->second.empty()) {
            return it->second;
        }
    } catch (const std::exception& error) {
        spdlog::debug("Error reading config for reranker model: {}", error.what());
    }
    return {};
}

int ConfigResolver::readTimeoutMs(const char* envName, int defaultMs, int minMs) {
    if (auto value = yams::config::read_env_int(envName).value) {
        return std::max(minMs, *value);
    }
    return defaultMs;
}

} // namespace yams::daemon
