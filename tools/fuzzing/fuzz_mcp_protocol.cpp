// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/mcp/mcp_server.h>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string_view>

namespace {

class FuzzNullTransport final : public yams::mcp::ITransport {
public:
    yams::mcp::MessageResult receive() override {
        return yams::Error{yams::ErrorCode::NetworkError, "EOF"};
    }
    void send(const nlohmann::json&) override {}
    yams::mcp::TransportState getState() const override {
        return yams::mcp::TransportState::Connected;
    }
    bool isConnected() const override { return true; }
    void close() override {}
};

} // namespace

extern "C" int LLVMFuzzerInitialize(int*, char***) {
    spdlog::set_level(spdlog::level::off);
    return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (!data || size == 0 || size > 32768) {
        return 0;
    }

    auto parsed = nlohmann::json::parse(data, data + size, nullptr, /*allow_exceptions=*/false);
    if (parsed.is_discarded() || !parsed.is_object()) {
        return 0;
    }

    // Never allow a fuzz input to trigger blocking daemon calls via tools/call or start().
    static auto server =
        std::make_shared<yams::mcp::MCPServer>(std::make_unique<FuzzNullTransport>());
    if (parsed.contains("method") && parsed["method"].is_string()) {
        const auto& method = parsed["method"].get_ref<const std::string&>();
        if (method == "tools/call" || method == "shutdown" || method == "exit") {
            return 0;
        }
    }
    auto res = server->handleRequestPublic(parsed);
    if (res.has_value() && res.value().is_object()) {
        // JSON-RPC 2.0 invariant: response must contain jsonrpc="2.0" and either result or error.
        if (res.value().contains("jsonrpc") && res.value()["jsonrpc"] != "2.0") {
            __builtin_trap();
        }
    }
    return 0;
}
