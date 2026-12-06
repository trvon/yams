#pragma once

#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <yams/core/types.h>

// Forward declarations
struct sqlite3;

namespace yams::cli {

// Forward declaration
class YamsCLI;

} // namespace yams::cli

namespace yams::cli::vecutil {

// ============================================================================
// Dimension Resolution
// ============================================================================

/// Result of dimension resolution with source tracking
struct DimensionResolution {
    size_t dimension{0};
    std::string source; // "db", "config", "env", "generator", "model", "heuristic"

    explicit operator bool() const { return dimension > 0; }
};

/// Resolve embedding dimension using priority: db -> config -> env -> generator -> model ->
/// heuristic
/// @param cli The CLI context (may be nullptr for standalone use)
/// @param dataPath The data directory path
/// @return DimensionResolution with dimension and source
DimensionResolution resolveEmbeddingDimension(YamsCLI* cli, const std::filesystem::path& dataPath);

/// Get dimension from existing vector DB schema
/// @param dbPath Path to vectors.db
/// @return Dimension if found, nullopt otherwise
std::optional<size_t> getDimensionFromDb(const std::filesystem::path& dbPath);

/// Get model dimension from model metadata files (config.json, sentence_bert_config.json, etc.)
/// @param dataDir The data directory containing models/
/// @param modelName The model name
/// @return Dimension if found in metadata, nullopt otherwise
std::optional<size_t> getModelDimensionFromMetadata(const std::filesystem::path& dataDir,
                                                    const std::string& modelName);

/// Get model dimension by name heuristic (MiniLM -> 384, nomic/mpnet -> 768, etc.)
/// Use getModelDimensionFromMetadata first when data directory is available.
/// @param modelName The model name
/// @return Dimension if recognized, nullopt otherwise
std::optional<size_t> getModelDimensionHeuristic(const std::string& modelName);

/// Normalize an embedding backend label from config or daemon status into canonical
/// names ("simeon", "onnxruntime", "auto", "daemon", etc.).
std::string normalizeEmbeddingBackend(std::string_view raw);

/// Return true if a stored vectors.model_id or model name belongs to the Simeon embedding space.
bool isSimeonSpaceIdentity(std::string_view identity);

/// Return true if a stored vectors.model_id is compatible with the given ONNX model name.
bool modelSpaceMatchesOnnxModel(std::string_view storedModelId, std::string_view modelName);

/// Resolved target dimension and coordinate-space identity for an active Simeon encoder profile.
struct SimeonProfileTarget {
    size_t dimension{1024};
    std::string profileName{"simeon-default"}; // e.g. "simeon-v1-384", "static", "simeon-default"
    std::string spaceIdentity;                 // e.g. "simeon-v1-384", "simeon-config-v1:...", ...
    std::string dimSource{
        "simeon_default"}; // e.g. "simeon_profile(simeon-v1-384)", "simeon_default"
};

/// Resolve the effective Simeon encoder profile dimension and coordinate-space identity from an
/// explicit config file (plus Simeon environment overrides), matching
/// SimeonBackend::resolveEncoder.
SimeonProfileTarget resolveSimeonProfileTarget(const std::filesystem::path& configPath,
                                               std::optional<size_t> configuredDim = std::nullopt);

/// Discover the first installed ONNX model under <dataDir>/models/*/model.onnx (sorted).
std::optional<std::string> discoverFirstOnnxModel(const std::filesystem::path& dataDir);

/// Read-only probe returning the first non-empty stored vectors.model_id in vectors.db, if any.
std::optional<std::string> peekEmbeddingSpaceFromDb(const std::filesystem::path& dbPath);

/// Read-only probe of vectors.db for any stored vectors.model_id incompatible with the
/// active backend, preferred model, and (when Simeon) expected coordinate-space identity.
std::optional<std::string>
detectForeignEmbeddingSpace(const std::filesystem::path& dbPath, const std::string& backend,
                            const std::string& preferredModel,
                            const std::string& expectedSimeonSpaceIdentity = "");

// ============================================================================
// Vec0 Module and Schema Validation
// ============================================================================

/// Result of schema validation
struct SchemaValidation {
    bool exists{false};              // Does the DB file exist?
    bool vec0Available{false};       // Is vec0 module loaded?
    bool schemaValid{false};         // Is vectors (V2+) or doc_embeddings (V1) schema valid?
    bool usesVec0{false};            // Does schema have a vec0 virtual table?
    bool hasVectorsTable{false};     // Modern V2+ `vectors` table present?
    std::optional<size_t> dimension; // Extracted dimension from schema/data
    std::string ddl;                 // Raw DDL for debugging
    std::string error;               // Error message if any
};

/// Validate vector DB schema and vec0 module availability
/// @param dbPath Path to vectors.db
/// @return SchemaValidation result
SchemaValidation validateVecSchema(const std::filesystem::path& dbPath);

/// Check if vec0 module is available in a database connection
/// @param db Open sqlite3 connection
/// @return true if vec0 module is loaded
bool isVec0Available(sqlite3* db);

/// Initialize vec0 module in a database connection
/// @param db Open sqlite3 connection
/// @return Result with error on failure
Result<void> initVecModule(sqlite3* db);

// ============================================================================
// Database File Operations
// ============================================================================

/// Write vector sentinel JSON file (metadata about vector schema)
/// @param dataDir Data directory
/// @param dim Embedding dimension
void writeVectorSentinel(const std::filesystem::path& dataDir, size_t dim);

} // namespace yams::cli::vecutil
