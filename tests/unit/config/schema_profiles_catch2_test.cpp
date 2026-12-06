// Copyright (c) 2026 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

#include <catch2/catch_test_macros.hpp>

#include <yams/config/schema_profiles.h>

#include "../../common/test_helpers_catch2.h"

#include <chrono>
#include <filesystem>
#include <fstream>
#include <string>
#ifndef _WIN32
#include <unistd.h>
#endif

namespace {

using namespace yams::config;

class SchemaProfilesFixture {
public:
    SchemaProfilesFixture()
        : dir_("yams_schema_profiles_"), configPath_(dir_.path() / "config.toml"),
          schemasPath_(dir_.path() / "schemas.toml"),
          configEnv_("YAMS_CONFIG", configPath_.string()),
          compatConfigEnv_("YAMS_CONFIG_PATH", std::nullopt) {
        clearSchemaProfilesCache();
    }

    ~SchemaProfilesFixture() { clearSchemaProfilesCache(); }

    std::filesystem::path writeSchemas(std::string_view content) const {
        std::ofstream stream(schemasPath_, std::ios::trunc);
        REQUIRE(stream.good());
        stream << content;
        stream.close();
        REQUIRE(stream.good());
        return schemasPath_;
    }

    const std::filesystem::path& schemasPath() const { return schemasPath_; }

private:
    yams::test::TempDirGuard dir_;
    std::filesystem::path configPath_;
    std::filesystem::path schemasPath_;
    yams::test::ScopedEnvVar configEnv_;
    yams::test::ScopedEnvVar compatConfigEnv_;
};

} // namespace

TEST_CASE_METHOD(SchemaProfilesFixture, "absent schemas.toml is an immediate no-op",
                 "[config][schema_profiles]") {
    CHECK(getSchemaProfilesPath() == schemasPath());
    auto has = hasSchemaProfiles();
    REQUIRE(has.has_value());
    CHECK_FALSE(has.value());

    SchemaValidationInput input;
    input.metadata = {{"schema", "nonexistent"}, {"anything", "value"}};
    input.collection = "research";
    input.tags = {"decision"};

    auto res = validateMetadataAgainstSchemas(input);
    REQUIRE(res.has_value());
    CHECK(res.value().matchedProfiles.empty());
    CHECK(res.value().warnings.empty());
}

TEST_CASE_METHOD(SchemaProfilesFixture, "parses profiles, arrays, booleans, and enum tables",
                 "[config][schema_profiles][parse]") {
    writeSchemas(R"toml(
[profiles.engineering]
match_metadata = ["mode=engineering", "team=core"]
match_collection = "research"
match_tag = "decision"
default = false
required = ["task", "phase", "owner", "source"]
optional = ["mode", "team", "agent_id", "status", "trace_id"]
allow_extra = false
mode = "error"

[profiles.engineering.enum]
phase = ["start", "checkpoint", "complete"]
source = ["code", "note", "decision", "research", "evidence"]

[profiles.advisory]
default = true
required = ["owner"]
mode = "warn"
)toml");

    auto loaded = loadSchemaProfiles(schemasPath());
    REQUIRE(loaded.has_value());
    const auto& profiles = loaded.value().profiles;
    REQUIRE(profiles.size() == 2);

    const auto& eng = profiles.at("engineering");
    CHECK(eng.name == "engineering");
    REQUIRE(eng.matchMetadata.size() == 2);
    CHECK(eng.matchMetadata[0].key == "mode");
    CHECK(eng.matchMetadata[0].value == "engineering");
    CHECK(eng.matchMetadata[1].key == "team");
    CHECK(eng.matchMetadata[1].value == "core");
    CHECK(eng.matchCollections == std::vector<std::string>{"research"});
    CHECK(eng.matchTags == std::vector<std::string>{"decision"});
    CHECK_FALSE(eng.isDefault);
    CHECK(eng.required == std::vector<std::string>{"task", "phase", "owner", "source"});
    CHECK(eng.optional ==
          std::vector<std::string>{"mode", "team", "agent_id", "status", "trace_id"});
    CHECK_FALSE(eng.allowExtra);
    CHECK(eng.mode == SchemaValidationMode::Error);
    REQUIRE(eng.enums.contains("phase"));
    CHECK(eng.enums.at("phase") == std::vector<std::string>{"start", "checkpoint", "complete"});
    REQUIRE(eng.enums.contains("source"));
    CHECK(eng.enums.at("source").size() == 5);

    const auto& advisory = profiles.at("advisory");
    CHECK(advisory.isDefault);
    CHECK(advisory.allowExtra);
    CHECK(advisory.mode == SchemaValidationMode::Warn);
}

TEST_CASE_METHOD(SchemaProfilesFixture, "rejects malformed TOML and invalid profile fields",
                 "[config][schema_profiles][parse]") {
    SECTION("unclosed section header") {
        writeSchemas("[profiles.broken\nrequired = [\"task\"]\n");
        auto loaded = loadSchemaProfiles(schemasPath());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().code == yams::ErrorCode::InvalidData);
    }

    SECTION("unclosed array") {
        writeSchemas("[profiles.broken]\nrequired = [\"task\", \"phase\"\n");
        auto loaded = loadSchemaProfiles(schemasPath());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().code == yams::ErrorCode::InvalidData);
    }

    SECTION("unclosed string quote") {
        writeSchemas("[profiles.broken]\nmode = \"error\n");
        auto loaded = loadSchemaProfiles(schemasPath());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().code == yams::ErrorCode::InvalidData);
    }

    SECTION("missing equals sign") {
        writeSchemas("[profiles.broken]\nnot_a_kv_line\n");
        auto loaded = loadSchemaProfiles(schemasPath());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().code == yams::ErrorCode::InvalidData);
    }

    SECTION("key outside profile section") {
        writeSchemas("required = [\"task\"]\n");
        auto loaded = loadSchemaProfiles(schemasPath());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().code == yams::ErrorCode::InvalidData);
    }

    SECTION("invalid mode") {
        writeSchemas("[profiles.broken]\nmode = \"strict\"\n");
        auto loaded = loadSchemaProfiles(schemasPath());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().code == yams::ErrorCode::InvalidData);
        CHECK(loaded.error().message.find("Invalid mode") != std::string::npos);
    }

    SECTION("invalid boolean") {
        writeSchemas("[profiles.broken]\nallow_extra = \"maybe\"\n");
        auto loaded = loadSchemaProfiles(schemasPath());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().code == yams::ErrorCode::InvalidData);
    }

    SECTION("invalid match_metadata without equals") {
        writeSchemas("[profiles.broken]\nmatch_metadata = \"mode_only\"\n");
        auto loaded = loadSchemaProfiles(schemasPath());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().code == yams::ErrorCode::InvalidData);
    }

    SECTION("unknown profile key") {
        writeSchemas("[profiles.broken]\nrequried = [\"task\"]\n");
        auto loaded = loadSchemaProfiles(schemasPath());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().code == yams::ErrorCode::InvalidData);
    }

    SECTION("missing comma between array elements") {
        writeSchemas("[profiles.broken]\nrequired = [\"task\" \"phase\"]\n");
        auto loaded = loadSchemaProfiles(schemasPath());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().code == yams::ErrorCode::InvalidData);
    }

    SECTION("nested arrays are rejected") {
        writeSchemas("[profiles.broken]\nrequired = [[\"task\"]]\n");
        auto loaded = loadSchemaProfiles(schemasPath());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().code == yams::ErrorCode::InvalidData);
    }

    SECTION("directory path is rejected with InvalidData") {
        auto loaded = loadSchemaProfiles(schemasPath().parent_path());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().code == yams::ErrorCode::InvalidData);
    }

    SECTION("duplicate key in profile section is rejected with InvalidData") {
        writeSchemas(R"toml(
[profiles.broken]
required = ["task"]
required = ["owner"]
)toml");
        auto loaded = loadSchemaProfiles(schemasPath());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().code == yams::ErrorCode::InvalidData);
        CHECK(loaded.error().message.find("duplicate key") != std::string::npos);
    }

    SECTION("duplicate enum key in enum table is rejected with InvalidData") {
        writeSchemas(R"toml(
[profiles.broken]
required = ["phase"]

[profiles.broken.enum]
phase = ["start", "complete"]
phase = ["draft", "final"]
)toml");
        auto loaded = loadSchemaProfiles(schemasPath());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().code == yams::ErrorCode::InvalidData);
        CHECK(loaded.error().message.find("duplicate key") != std::string::npos);
    }

    SECTION("duplicate enum key across inline and enum table syntax is rejected with InvalidData") {
        writeSchemas(R"toml(
[profiles.broken]
required = ["phase"]
enum.phase = ["start", "complete"]

[profiles.broken.enum]
phase = ["draft", "final"]
)toml");
        auto loaded = loadSchemaProfiles(schemasPath());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().code == yams::ErrorCode::InvalidData);
        CHECK(loaded.error().message.find("duplicate key") != std::string::npos);
    }

    SECTION("duplicate profile section header is rejected with InvalidData") {
        writeSchemas(R"toml(
[profiles.broken]
required = ["task"]

[profiles.broken]
optional = ["owner"]
)toml");
        auto loaded = loadSchemaProfiles(schemasPath());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().code == yams::ErrorCode::InvalidData);
        CHECK(loaded.error().message.find("duplicate section") != std::string::npos);
    }

    SECTION("duplicate enum section header is rejected with InvalidData") {
        writeSchemas(R"toml(
[profiles.broken]
required = ["phase"]

[profiles.broken.enum]
phase = ["start"]

[profiles.broken.enum]
source = ["note"]
)toml");
        auto loaded = loadSchemaProfiles(schemasPath());
        REQUIRE_FALSE(loaded.has_value());
        CHECK(loaded.error().code == yams::ErrorCode::InvalidData);
        CHECK(loaded.error().message.find("duplicate section") != std::string::npos);
    }
}

TEST_CASE_METHOD(SchemaProfilesFixture,
                 "supports multiline arrays and preserves quoted scalar tokens",
                 "[config][schema_profiles][parse]") {
    writeSchemas(R"toml(
[profiles.multiline]
required = [
  "task", # first required key
  "phase",
]
optional = [
  "status",
]

[profiles.multiline.enum]
phase = [
  "start",
  "complete",
]

[profiles.bracket_scalar]
match_collection = "[research]"
required = ["task"]

[profiles.unclosed_bracket_scalar]
match_collection = "[unclosed"
required = ["owner"]

[profiles.escaped_quote_scalar]
match_collection = "foo\"bar"
required = ["source"]
)toml");

    auto loaded = loadSchemaProfiles(schemasPath());
    REQUIRE(loaded.has_value());
    const auto& profiles = loaded.value().profiles;

    const auto& multi = profiles.at("multiline");
    CHECK(multi.required == std::vector<std::string>{"task", "phase"});
    CHECK(multi.optional == std::vector<std::string>{"status"});
    CHECK(multi.enums.at("phase") == std::vector<std::string>{"start", "complete"});

    CHECK(profiles.at("bracket_scalar").matchCollections == std::vector<std::string>{"[research]"});
    CHECK(profiles.at("unclosed_bracket_scalar").matchCollections ==
          std::vector<std::string>{"[unclosed"});
    CHECK(profiles.at("escaped_quote_scalar").matchCollections ==
          std::vector<std::string>{"foo\"bar"});

    SchemaValidationInput bracketInput;
    bracketInput.collection = "[research]";
    auto bracketRes = validateMetadataAgainstSchemas(bracketInput);
    REQUIRE_FALSE(bracketRes.has_value());
    CHECK(bracketRes.error().code == yams::ErrorCode::ValidationError);
    CHECK(bracketRes.error().message.find("bracket_scalar") != std::string::npos);

    SchemaValidationInput escapedInput;
    escapedInput.collection = "foo\"bar";
    escapedInput.metadata = {{"source", "note"}};
    auto escapedRes = validateMetadataAgainstSchemas(escapedInput);
    REQUIRE(escapedRes.has_value());
    CHECK(escapedRes.value().matchedProfiles == std::vector<std::string>{"escaped_quote_scalar"});
}

TEST_CASE_METHOD(SchemaProfilesFixture,
                 "explicit schema selection activates named profile and fails closed on unknown",
                 "[config][schema_profiles][activation]") {
    writeSchemas(R"toml(
[profiles.base]
default = true
required = ["owner"]

[profiles.release]
required = ["task", "phase"]

[profiles.release.enum]
phase = ["start", "checkpoint", "complete"]
)toml");

    SECTION("explicit known profile selects only that profile") {
        SchemaValidationInput input;
        input.metadata = {{"schema", "release"}, {"task", "ship"}, {"phase", "complete"}};

        auto res = validateMetadataAgainstSchemas(input);
        REQUIRE(res.has_value());
        CHECK(res.value().matchedProfiles == std::vector<std::string>{"release"});
    }

    SECTION("explicit unknown profile fails closed with ValidationError") {
        SchemaValidationInput input;
        input.metadata = {{"schema", "does_not_exist"}, {"owner", "alice"}};

        auto res = validateMetadataAgainstSchemas(input);
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == yams::ErrorCode::ValidationError);
        CHECK(res.error().message.find("does_not_exist") != std::string::npos);
    }

    SECTION("explicit empty schema value fails closed with ValidationError") {
        SchemaValidationInput input;
        input.metadata = {{"schema", "   "}};

        auto res = validateMetadataAgainstSchemas(input);
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == yams::ErrorCode::ValidationError);
    }
}

TEST_CASE_METHOD(SchemaProfilesFixture,
                 "matcher activation evaluates metadata, collection, tag, and default triggers",
                 "[config][schema_profiles][activation]") {
    writeSchemas(R"toml(
[profiles.eng_handoff]
match_metadata = "mode=engineering,source=decision"
required = ["task", "owner"]

[profiles.research_decision]
match_collection = "research"
match_tag = "decision"
required = ["hypothesis"]

[profiles.fallback_default]
default = true
required = ["trace_id"]
)toml");

    SECTION("default profile activates even without trigger matches") {
        SchemaValidationInput input;
        input.metadata = {{"trace_id", "tr-1"}};

        auto res = validateMetadataAgainstSchemas(input);
        REQUIRE(res.has_value());
        CHECK(res.value().matchedProfiles == std::vector<std::string>{"fallback_default"});
    }

    SECTION("match_metadata requires all comma-separated pairs to match") {
        SchemaValidationInput partial;
        partial.metadata = {{"mode", "engineering"}, {"trace_id", "tr-1"}};
        auto partialRes = validateMetadataAgainstSchemas(partial);
        REQUIRE(partialRes.has_value());
        CHECK(partialRes.value().matchedProfiles == std::vector<std::string>{"fallback_default"});

        SchemaValidationInput full;
        full.metadata = {{"mode", "engineering"}, {"source", "decision"}, {"trace_id", "tr-1"}};
        auto fullRes = validateMetadataAgainstSchemas(full);
        REQUIRE_FALSE(fullRes.has_value());
        CHECK(fullRes.error().code == yams::ErrorCode::ValidationError);
        CHECK(fullRes.error().message.find("eng_handoff") != std::string::npos);
        CHECK(fullRes.error().message.find("task") != std::string::npos);
        CHECK(fullRes.error().message.find("owner") != std::string::npos);
    }

    SECTION("combined match_collection and match_tag both must match") {
        SchemaValidationInput onlyCollection;
        onlyCollection.collection = "research";
        onlyCollection.metadata = {{"trace_id", "tr-1"}};
        auto colRes = validateMetadataAgainstSchemas(onlyCollection);
        REQUIRE(colRes.has_value());
        CHECK(colRes.value().matchedProfiles == std::vector<std::string>{"fallback_default"});

        SchemaValidationInput both;
        both.collection = "research";
        both.tags = {"decision"};
        both.metadata = {{"trace_id", "tr-1"}};
        auto bothRes = validateMetadataAgainstSchemas(both);
        REQUIRE_FALSE(bothRes.has_value());
        CHECK(bothRes.error().code == yams::ErrorCode::ValidationError);
        CHECK(bothRes.error().message.find("research_decision") != std::string::npos);
        CHECK(bothRes.error().message.find("hypothesis") != std::string::npos);

        both.metadata["hypothesis"] = "H1";
        auto okRes = validateMetadataAgainstSchemas(both);
        REQUIRE(okRes.has_value());
        CHECK(okRes.value().matchedProfiles ==
              std::vector<std::string>{"fallback_default", "research_decision"});
    }
}

TEST_CASE_METHOD(SchemaProfilesFixture,
                 "enforces required, non-empty, enum, and allow_extra = false rules",
                 "[config][schema_profiles][rules]") {
    writeSchemas(R"toml(
[profiles.strict_note]
required = ["task", "phase"]
optional = ["status"]
allow_extra = false

[profiles.strict_note.enum]
phase = ["start", "checkpoint", "complete"]
severity = ["low", "high"]
)toml");

    SECTION("valid metadata with reserved internal keys passes") {
        SchemaValidationInput input;
        input.collection = "notes";
        input.tags = {"decision"};
        input.metadata = {{"schema", "strict_note"},
                          {"task", "t-42"},
                          {"phase", "checkpoint"},
                          {"status", "active"},
                          {"severity", "high"},
                          {"collection", "notes"},
                          {"session", "s1"},
                          {"session_id", "sid-1"},
                          {"session_uuid", "uuid-1234"},
                          {"instance_id", "inst-99"},
                          {"tag", "extra"},
                          {"tag:decision", "decision"},
                          {"yams:kg_enrichment", "done"}};

        auto res = validateMetadataAgainstSchemas(input);
        REQUIRE(res.has_value());
    }

    SECTION("MCP session_uuid and instance_id keys are accepted under allow_extra = false") {
        SchemaValidationInput input;
        input.metadata = {{"schema", "strict_note"},
                          {"task", "t-42"},
                          {"phase", "start"},
                          {"session_uuid", "550e8400-e29b-41d4-a716-446655440000"},
                          {"instance_id", "mcp-instance-1"}};

        auto res = validateMetadataAgainstSchemas(input);
        REQUIRE(res.has_value());
        CHECK(res.value().matchedProfiles == std::vector<std::string>{"strict_note"});
    }

    SECTION("match_metadata trigger keys are allowed under allow_extra = false") {
        writeSchemas(R"toml(
[profiles.triggered_strict]
match_metadata = ["mode=engineering"]
required = ["task"]
allow_extra = false
)toml");

        SchemaValidationInput input;
        input.metadata = {{"mode", "engineering"}, {"task", "t-99"}};

        auto res = validateMetadataAgainstSchemas(input);
        REQUIRE(res.has_value());
        CHECK(res.value().matchedProfiles == std::vector<std::string>{"triggered_strict"});
    }

    SECTION("request collection takes precedence over metadata collection and tag:<name> uses key "
            "suffix") {
        writeSchemas(R"toml(
[profiles.collection_enum]
match_tag = "decision"
required = ["collection"]

[profiles.collection_enum.enum]
collection = ["research"]

[profiles.true_tag_only]
match_tag = "true"
required = ["never_present"]
)toml");

        SchemaValidationInput input;
        input.collection = "research";
        input.metadata = {{"collection", "stale_value"}, {"tag:decision", "true"}};

        auto res = validateMetadataAgainstSchemas(input);
        REQUIRE(res.has_value());
        CHECK(res.value().matchedProfiles == std::vector<std::string>{"collection_enum"});
    }

    SECTION("collects missing required, empty required, bad enum, and unexpected key together") {
        SchemaValidationInput input;
        input.metadata = {{"schema", "strict_note"},
                          {"task", "   "},
                          {"phase", "invalid_phase"},
                          {"rogue_key", "nope"}};

        auto res = validateMetadataAgainstSchemas(input);
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == yams::ErrorCode::ValidationError);
        const auto& msg = res.error().message;
        CHECK(msg.find("strict_note") != std::string::npos);
        CHECK(msg.find("task") != std::string::npos);
        CHECK(msg.find("invalid_phase") != std::string::npos);
        CHECK(msg.find("rogue_key") != std::string::npos);
    }

    SECTION("missing required key reports clearly") {
        SchemaValidationInput input;
        input.metadata = {{"schema", "strict_note"}, {"phase", "start"}};

        auto res = validateMetadataAgainstSchemas(input);
        REQUIRE_FALSE(res.has_value());
        CHECK(res.error().code == yams::ErrorCode::ValidationError);
        CHECK(res.error().message.find("missing required metadata key 'task'") !=
              std::string::npos);
    }
}

TEST_CASE_METHOD(SchemaProfilesFixture, "mode = warn logs and returns warnings without rejecting",
                 "[config][schema_profiles][mode]") {
    writeSchemas(R"toml(
[profiles.soft]
default = true
required = ["task", "owner"]
mode = "warn"

[profiles.soft.enum]
phase = ["start", "complete"]
)toml");

    SchemaValidationInput input;
    input.metadata = {{"phase", "midway"}};

    auto res = validateMetadataAgainstSchemas(input);
    REQUIRE(res.has_value());
    CHECK(res.value().matchedProfiles == std::vector<std::string>{"soft"});
    REQUIRE(res.value().warnings.size() == 1);
    CHECK(res.value().warnings[0].find("soft") != std::string::npos);
    CHECK(res.value().warnings[0].find("task") != std::string::npos);
    CHECK(res.value().warnings[0].find("owner") != std::string::npos);
    CHECK(res.value().warnings[0].find("midway") != std::string::npos);
}

TEST_CASE_METHOD(SchemaProfilesFixture, "cache invalidates immediately on file edit and deletion",
                 "[config][schema_profiles][cache]") {
    writeSchemas(R"toml(
[profiles.live]
default = true
required = ["task"]
mode = "error"
)toml");

    SchemaValidationInput input;
    input.metadata = {{"owner", "alice"}};

    // Initial load: fails because 'task' is required.
    auto first = validateMetadataAgainstSchemas(input);
    REQUIRE_FALSE(first.has_value());
    CHECK(first.error().code == yams::ErrorCode::ValidationError);

    // Edit file (both content length and mtime bumped for coarse-tick filesystems).
    writeSchemas(R"toml(
[profiles.live]
default = true
required = ["owner"]
optional = ["notes_extra_padding"]
mode = "error"
)toml");
    std::error_code mtimeEc;
    const auto bumped =
        std::filesystem::last_write_time(schemasPath(), mtimeEc) + std::chrono::seconds(2);
    if (!mtimeEc) {
        std::filesystem::last_write_time(schemasPath(), bumped, mtimeEc);
    }

    auto afterEdit = validateMetadataAgainstSchemas(input);
    REQUIRE(afterEdit.has_value());
    CHECK(afterEdit.value().matchedProfiles == std::vector<std::string>{"live"});

    // Delete file -> reverts to immediate no-op.
    REQUIRE(std::filesystem::remove(schemasPath()));
    auto hasAfterDelete = hasSchemaProfiles();
    REQUIRE(hasAfterDelete.has_value());
    CHECK_FALSE(hasAfterDelete.value());

    SchemaValidationInput unknownSchemaInput;
    unknownSchemaInput.metadata = {{"schema", "missing"}};
    auto afterDelete = validateMetadataAgainstSchemas(unknownSchemaInput);
    REQUIRE(afterDelete.has_value());
    CHECK(afterDelete.value().matchedProfiles.empty());
}

TEST_CASE_METHOD(SchemaProfilesFixture, "stat errors on schemas.toml fail closed with IOError",
                 "[config][schema_profiles][io_error]") {
    SECTION("parent path that is a regular file is treated as absent no-op") {
        const auto blockingFile = schemasPath().parent_path() / "not_a_dir";
        {
            std::ofstream out(blockingFile, std::ios::trunc);
            REQUIRE(out.good());
            out << "plain file\n";
        }
        const auto nestedConfig = blockingFile / "config.toml";
        yams::test::ScopedEnvVar nestedEnv("YAMS_CONFIG", nestedConfig.string());

        auto has = hasSchemaProfiles();
        REQUIRE(has.has_value());
        CHECK_FALSE(has.value());

        SchemaValidationInput input;
        input.metadata = {{"schema", "missing"}};
        auto res = validateMetadataAgainstSchemas(input);
        REQUIRE(res.has_value());
        CHECK(res.value().matchedProfiles.empty());
    }

    SECTION("symlink loop at schemas.toml fails closed with IOError") {
        std::error_code linkEc;
        std::filesystem::create_symlink("schemas.toml", schemasPath(), linkEc);
        if (!linkEc) {
            auto has = hasSchemaProfiles();
            REQUIRE_FALSE(has.has_value());
            CHECK(has.error().code == yams::ErrorCode::IOError);

            auto loaded = loadSchemaProfiles(schemasPath());
            REQUIRE_FALSE(loaded.has_value());
            CHECK(loaded.error().code == yams::ErrorCode::IOError);

            SchemaValidationInput input;
            input.metadata = {{"task", "t-1"}};
            auto validated = validateMetadataAgainstSchemas(input);
            REQUIRE_FALSE(validated.has_value());
            CHECK(validated.error().code == yams::ErrorCode::IOError);
        }
    }

#ifndef _WIN32
    SECTION("inaccessible parent directory fails closed with IOError") {
        if (::geteuid() != 0) {
            const auto lockedDir = schemasPath().parent_path() / "locked_cfg";
            std::filesystem::create_directories(lockedDir);
            const auto lockedConfig = lockedDir / "config.toml";
            const auto lockedSchemas = lockedDir / "schemas.toml";
            {
                std::ofstream out(lockedSchemas, std::ios::trunc);
                REQUIRE(out.good());
                out << "[profiles.strict]\ndefault = true\nrequired = [\"task\"]\n";
            }

            std::error_code permEc;
            std::filesystem::permissions(lockedDir, std::filesystem::perms::none,
                                         std::filesystem::perm_options::replace, permEc);
            REQUIRE_FALSE(permEc);

            struct RestorePerms {
                std::filesystem::path dir;
                ~RestorePerms() {
                    std::error_code ec;
                    std::filesystem::permissions(dir, std::filesystem::perms::owner_all,
                                                 std::filesystem::perm_options::replace, ec);
                }
            } restore{lockedDir};

            yams::test::ScopedEnvVar lockedEnv("YAMS_CONFIG", lockedConfig.string());
            clearSchemaProfilesCache();

            auto has = hasSchemaProfiles();
            REQUIRE_FALSE(has.has_value());
            CHECK(has.error().code == yams::ErrorCode::IOError);

            auto loaded = loadSchemaProfiles(lockedSchemas);
            REQUIRE_FALSE(loaded.has_value());
            CHECK(loaded.error().code == yams::ErrorCode::IOError);

            SchemaValidationInput input;
            input.metadata = {{"task", "t-1"}};
            auto validated = validateMetadataAgainstSchemas(input);
            REQUIRE_FALSE(validated.has_value());
            CHECK(validated.error().code == yams::ErrorCode::IOError);
        }
    }
#endif
}

TEST_CASE("bare filename YAMS_CONFIG resolves schemas.toml beside it",
          "[config][schema_profiles][path]") {
    yams::test::ScopedEnvVar configEnv("YAMS_CONFIG", "config.toml");
    yams::test::ScopedEnvVar compatConfigEnv("YAMS_CONFIG_PATH", std::nullopt);
    CHECK(getSchemaProfilesPath() == std::filesystem::path("schemas.toml"));
}
