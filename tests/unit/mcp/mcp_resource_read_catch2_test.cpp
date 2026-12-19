#include <catch2/catch_test_macros.hpp>

#include <filesystem>
#include <memory>
#include <optional>
#include <string>

#include <nlohmann/json.hpp>
#include <yams/mcp/mcp_server.h>

#include "../../common/test_helpers_catch2.h"

using json = nlohmann::json;

namespace {

class NullTransport : public yams::mcp::ITransport {
public:
    void send(const json&) override {}
    yams::mcp::MessageResult receive() override {
        return yams::Error{yams::ErrorCode::NotImplemented, "Null transport"};
    }
    bool isConnected() const override { return false; }
    void close() override {}
    yams::mcp::TransportState getState() const override {
        return yams::mcp::TransportState::Disconnected;
    }
};

yams::mcp::MessageResult readResourceResponse(const std::string& uri) {
    auto server = std::make_shared<yams::mcp::MCPServer>(std::make_unique<NullTransport>());
    json request = {
        {"jsonrpc", "2.0"}, {"id", 1}, {"method", "resources/read"}, {"params", {{"uri", uri}}}};

    return server->handleRequestPublic(request);
}

std::optional<json> parseResourcePayload(const json& response, const std::string& uri) {
    if (!response.contains("result") || !response["result"].contains("contents") ||
        !response["result"]["contents"].is_array() || response["result"]["contents"].size() != 1) {
        return std::nullopt;
    }

    const auto& content = response["result"]["contents"][0];
    if (!content.is_object() || content.value("uri", std::string{}) != uri ||
        content.value("mimeType", std::string{}) != "application/json" ||
        !content.contains("text") || !content["text"].is_string()) {
        return std::nullopt;
    }

    return json::parse(content["text"].get<std::string>(), nullptr, false);
}

} // namespace

TEST_CASE("MCP resources/read returns TextResourceContents array for yams://status",
          "[mcp][resources][read][status][catch2]") {
    const auto response = readResourceResponse("yams://status");
    REQUIRE(response.has_value());
    const auto payload = parseResourcePayload(response.value(), "yams://status");
    REQUIRE(payload.has_value());
    REQUIRE_FALSE(payload->is_discarded());

    REQUIRE(payload->is_object());
    if (payload->contains("error")) {
        const auto error = (*payload)["error"].get<std::string>();
        CHECK((error.find("status error:") == 0 || error == "status unavailable" ||
               error == "status exception"));
    } else {
        CHECK(payload->contains("running"));
        CHECK(payload->contains("ready"));
        CHECK(payload->contains("version"));
    }
}

TEST_CASE("MCP resources/read returns TextResourceContents array for yams://stats",
          "[mcp][resources][read][stats][catch2]") {
    const auto tempRoot = yams::test::make_temp_dir("mcp_res_stats_");
    struct Cleanup {
        std::filesystem::path dir;
        ~Cleanup() {
            std::error_code ec;
            std::filesystem::remove_all(dir, ec);
        }
    } cleanup{tempRoot};

    SECTION("returns error payload when local data directory does not exist") {
        const auto missingDir = tempRoot / "missing_data_dir";
        yams::test::ScopedEnvVar dataDirEnv("YAMS_DATA_DIR", missingDir.string());
        yams::test::ScopedEnvVar storageEnv("YAMS_STORAGE", missingDir.string());
        yams::test::ScopedEnvVar configEnv("YAMS_CONFIG", (tempRoot / "no-config.toml").string());

        const auto response = readResourceResponse("yams://stats");
        REQUIRE(response.has_value());
        const auto payload = parseResourcePayload(response.value(), "yams://stats");
        REQUIRE(payload.has_value());
        REQUIRE_FALSE(payload->is_discarded());

        REQUIRE(payload->contains("error"));
        CHECK((*payload)["error"] == "Storage not initialized");
    }

    SECTION("lazily initializes local storage when data directory exists") {
        const auto existingDir = tempRoot / "existing_data_dir";
        std::filesystem::create_directories(existingDir);
        yams::test::ScopedEnvVar dataDirEnv("YAMS_DATA_DIR", existingDir.string());
        yams::test::ScopedEnvVar storageEnv("YAMS_STORAGE", existingDir.string());
        yams::test::ScopedEnvVar configEnv("YAMS_CONFIG", (tempRoot / "no-config.toml").string());

        const auto response = readResourceResponse("yams://stats");
        REQUIRE(response.has_value());
        const auto payload = parseResourcePayload(response.value(), "yams://stats");
        REQUIRE(payload.has_value());
        REQUIRE_FALSE(payload->is_discarded());

        REQUIRE_FALSE(payload->contains("error"));
        CHECK(payload->contains("storage"));
        CHECK(payload->contains("health"));
    }
}

TEST_CASE("MCP resources/read returns TextResourceContents array for yams://recent",
          "[mcp][resources][read][recent][catch2]") {
    const auto tempRoot = yams::test::make_temp_dir("mcp_res_recent_");
    struct Cleanup {
        std::filesystem::path dir;
        ~Cleanup() {
            std::error_code ec;
            std::filesystem::remove_all(dir, ec);
        }
    } cleanup{tempRoot};

    const auto missingDir = tempRoot / "missing_data_dir";
    yams::test::ScopedEnvVar dataDirEnv("YAMS_DATA_DIR", missingDir.string());
    yams::test::ScopedEnvVar storageEnv("YAMS_STORAGE", missingDir.string());
    yams::test::ScopedEnvVar configEnv("YAMS_CONFIG", (tempRoot / "no-config.toml").string());

    const auto response = readResourceResponse("yams://recent");
    REQUIRE(response.has_value());
    const auto payload = parseResourcePayload(response.value(), "yams://recent");
    REQUIRE(payload.has_value());
    REQUIRE_FALSE(payload->is_discarded());

    REQUIRE(payload->contains("error"));
    CHECK((*payload)["error"] == "Metadata repository not initialized");
}
