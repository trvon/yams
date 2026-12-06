// Copyright (c) 2026 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#pragma once

#include <filesystem>
#include <map>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <yams/core/types.h>

namespace yams::config {

enum class SchemaValidationMode {
    Error,
    Warn,
};

struct SchemaMetadataMatcher {
    std::string key;
    std::string value;
};

struct SchemaProfile {
    std::string name;
    std::vector<SchemaMetadataMatcher> matchMetadata;
    std::vector<std::string> matchCollections;
    std::vector<std::string> matchTags;
    bool isDefault{false};
    std::vector<std::string> required;
    std::vector<std::string> optional;
    std::map<std::string, std::vector<std::string>> enums;
    bool allowExtra{true};
    SchemaValidationMode mode{SchemaValidationMode::Error};
};

struct SchemaProfileSet {
    std::map<std::string, SchemaProfile> profiles;
};

struct SchemaValidationInput {
    std::unordered_map<std::string, std::string> metadata;
    std::vector<std::string> tags;
    std::string collection;
    /// Optional keys inherited from persisted system/bookkeeping metadata (e.g. during
    /// updateMetadata) that should not trigger `allow_extra = false` unless explicitly
    /// supplied by the caller.
    std::unordered_set<std::string> ignoredExtraKeys;
};

struct SchemaValidationOutcome {
    std::vector<std::string> matchedProfiles;
    std::vector<std::string> warnings;
};

/// Resolve the active `schemas.toml` path beside `get_config_path()`, falling back to
/// `get_config_dir() / "schemas.toml"` only when `get_config_path()` is empty.
[[nodiscard]] std::filesystem::path getSchemaProfilesPath();

/// Fast existence check for the active `schemas.toml` path (zero parsing when absent).
/// Returns `false` only when the file is genuinely absent; returns `ErrorCode::IOError`
/// on filesystem stat errors (e.g. `EACCES`, `ELOOP`) so callers fail closed.
[[nodiscard]] Result<bool> hasSchemaProfiles();

/// Parse a `schemas.toml` file into a SchemaProfileSet.
/// Returns an empty SchemaProfileSet when the file does not exist.
[[nodiscard]] Result<SchemaProfileSet> loadSchemaProfiles(const std::filesystem::path& path);

/// Validate metadata against an already-loaded SchemaProfileSet.
/// Logs `spdlog::warn` for warn-mode violations and populates `SchemaValidationOutcome::warnings`.
[[nodiscard]] Result<SchemaValidationOutcome>
validateMetadataAgainstProfileSet(const SchemaProfileSet& profiles,
                                  const SchemaValidationInput& input);

/// Validate metadata against the active `schemas.toml` (cached by path, size, and mtime).
/// Immediate no-op returning an empty outcome when `schemas.toml` does not exist.
[[nodiscard]] Result<SchemaValidationOutcome>
validateMetadataAgainstSchemas(const SchemaValidationInput& input);

/// Validate metadata against an explicit `schemas.toml` path (cached by path, size, and mtime).
[[nodiscard]] Result<SchemaValidationOutcome>
validateMetadataAgainstSchemas(const SchemaValidationInput& input,
                               const std::filesystem::path& schemasPath);

/// Clear the in-process parsed schema profile cache (intended for tests).
void clearSchemaProfilesCache();

} // namespace yams::config
