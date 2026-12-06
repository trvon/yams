#pragma once

#include <filesystem>
#include <map>
#include <string>
#include <vector>
#include <yams/common/transparent_hash.h>
#include <yams/core/types.h>

namespace yams::config {

struct ConfigVersion {
    int major = 3;
    int minor = 0;
    int patch = 0;

    std::string toString() const {
        return std::to_string(major) + "." + std::to_string(minor) + "." + std::to_string(patch);
    }
};

struct MigrationEntry {
    std::string old_key;
    std::string new_key;
    std::string default_value;
    std::string description;
    bool required = false;
};

class ConfigMigrator {
public:
    using ConfigSection = yams::common::OrderedStringMap<std::string>;
    using ConfigMap = yams::common::OrderedStringMap<ConfigSection>;

    ConfigMigrator() = default;
    ~ConfigMigrator() = default;

    Result<bool> needsMigration(const std::filesystem::path& configPath);
    Result<void> migrateToLatest(const std::filesystem::path& configPath, bool createBackup = true);
    Result<ConfigVersion> getConfigVersion(const std::filesystem::path& configPath);
    Result<void> createDefaultLatestConfig(const std::filesystem::path& configPath);
    Result<void> validateLatestConfig(const std::filesystem::path& configPath);
    static std::vector<MigrationEntry> getV1ToLatestMigrationMap();
    static ConfigMap getLatestConfigDefaults();
    static ConfigMap getLatestAdditiveDefaults();

    Result<std::vector<std::string>>
    updateLatestSchemaAdditive(const std::filesystem::path& configPath, bool makeBackup = true,
                               bool dryRun = false);

    Result<ConfigMap> parseTomlConfig(const std::filesystem::path& path);

private:
    Result<void> writeTomlConfig(const std::filesystem::path& path, const ConfigMap& config,
                                 const ConfigVersion& version);
    Result<std::filesystem::path> createBackup(const std::filesystem::path& configPath);
    ConfigMap mergeConfigs(const ConfigMap& oldConfig, const ConfigMap& newDefaults);
    void logMigration(const std::string& action, const std::string& details);
};

} // namespace yams::config
