// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <catch2/catch_test_macros.hpp>

#include <yams/config/config_migration.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <string>

namespace fs = std::filesystem;

namespace {

struct ScopedTempDir {
    fs::path path;
    explicit ScopedTempDir(const std::string& tag) {
        const auto nonce = std::chrono::steady_clock::now().time_since_epoch().count();
        path = fs::temp_directory_path() / ("yams_cfg_mig_" + tag + "_" + std::to_string(nonce));
        fs::create_directories(path);
    }
    ~ScopedTempDir() {
        std::error_code ec;
        fs::remove_all(path, ec);
    }
};

std::string readFile(const fs::path& p) {
    std::ifstream in(p);
    return std::string((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
}

} // namespace

TEST_CASE("ConfigMigrator creates backup on migrateToLatest and validates latest config",
          "[config][migration]") {
    ScopedTempDir tmp("backup");
    const fs::path cfgPath = tmp.path / "config.toml";

    // Write a minimal v1 config that requires migration.
    {
        std::ofstream out(cfgPath);
        out << "[core]\n"
            << "data_dir = \"/tmp/yams-test-data\"\n"
            << "[storage]\n"
            << "engine = \"local\"\n";
    }

    yams::config::ConfigMigrator migrator;
    auto needs = migrator.needsMigration(cfgPath);
    REQUIRE(needs.has_value());
    CHECK(needs.value());

    auto mig = migrator.migrateToLatest(cfgPath, /*createBackup=*/true);
    REQUIRE(mig.has_value());

    // Verify a backup file (config.backup.<timestamp>.toml) was created alongside config.toml.
    std::size_t backupCount = 0;
    for (const auto& entry : fs::directory_iterator(tmp.path)) {
        const auto name = entry.path().filename().string();
        if (name.find(".backup.") != std::string::npos) {
            ++backupCount;
        }
    }
    CHECK(backupCount >= 1);

    auto version = migrator.getConfigVersion(cfgPath);
    REQUIRE(version.has_value());
    CHECK(version.value().major >= 3);

    auto report = migrator.validateLatestConfigReport(cfgPath);
    REQUIRE(report.has_value());
    CHECK(report.value().empty());
}

TEST_CASE("ConfigMigrator updateLatestSchemaAdditive honors dryRun and preserves user values",
          "[config][migration]") {
    ScopedTempDir tmp("additive");
    const fs::path cfgPath = tmp.path / "config.toml";

    // Minimal v3 config missing additive defaults while setting a custom user value.
    {
        std::ofstream out(cfgPath);
        out << "[version]\n"
            << "config_version = 3\n"
            << "[core]\n"
            << "data_dir = \"/custom/user/dir\"\n";
    }
    const std::string before = readFile(cfgPath);

    yams::config::ConfigMigrator migrator;
    auto dryAdded = migrator.updateLatestSchemaAdditive(cfgPath, /*makeBackup=*/false,
                                                        /*dryRun=*/true);
    REQUIRE(dryAdded.has_value());
    CHECK_FALSE(dryAdded.value().empty());
    // Dry run must not modify the file on disk.
    CHECK(readFile(cfgPath) == before);

    auto appliedAdded = migrator.updateLatestSchemaAdditive(cfgPath, /*makeBackup=*/true,
                                                            /*dryRun=*/false);
    REQUIRE(appliedAdded.has_value());
    CHECK(appliedAdded.value().size() == dryAdded.value().size());

    const std::string after = readFile(cfgPath);
    CHECK(after.find("/custom/user/dir") != std::string::npos);

    // Second additive pass adds far fewer keys (preserving existing keys and user values).
    auto secondPass = migrator.updateLatestSchemaAdditive(cfgPath, /*makeBackup=*/false,
                                                          /*dryRun=*/false);
    REQUIRE(secondPass.has_value());
    CHECK(secondPass.value().size() < appliedAdded.value().size());
    CHECK(readFile(cfgPath).find("/custom/user/dir") != std::string::npos);
}

TEST_CASE("ConfigMigrator reports validation error on missing config file", "[config][migration]") {
    ScopedTempDir tmp("missing");
    const fs::path missing = tmp.path / "does_not_exist.toml";

    yams::config::ConfigMigrator migrator;
    CHECK_FALSE(migrator.validateLatestConfigReport(missing).has_value());
    // migrateToLatest on a missing file initializes a fresh default latest config.
    REQUIRE(migrator.migrateToLatest(missing, /*createBackup=*/false).has_value());
    CHECK(fs::exists(missing));
}
