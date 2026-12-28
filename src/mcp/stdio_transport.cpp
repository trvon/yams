#include <yams/config/config_helpers.h>
#include <yams/mcp/mcp_server.h>

#include <spdlog/spdlog.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdlib>
#include <exception>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>

namespace yams::mcp {

// Non-blocking send: writer thread retired; unified outbound path in MCPServer handles ordering
void StdioTransport::sendAsync(json message) {
    if (state_.load() != TransportState::Connected) {
        return;
    }
    send(message);
}

StdioTransport::StdioTransport() {
    // Process-global standard-stream configuration belongs to the executable entry point.
    // A transport can be embedded with redirected streams, so construction must preserve
    // the caller's stream buffers and synchronization policy.
    state_.store(TransportState::Connected);
}

StdioTransport::~StdioTransport() {
    state_.store(TransportState::Closing);
}

void StdioTransport::send(const json& message) {
    auto currentState = state_.load();
    if (currentState == TransportState::Connected) {
        try {
            std::lock_guard<std::mutex> lock(outMutex_);
            sendSerialized(message.dump());
        } catch (const std::exception& e) {
            spdlog::error("StdioTransport::send exception: {}", e.what());
        } catch (...) {
            spdlog::error("StdioTransport::send unknown exception");
        }
    }
}

void StdioTransport::sendNdjson(const json& message) {
    // For stdio transport, sendNdjson() is identical to send()
    // Both output MCP spec-compliant NDJSON
    send(message);
}

void StdioTransport::sendFramedSerialized(const std::string& payload) {
    if (state_.load() != TransportState::Connected) {
        return;
    }
    try {
        std::lock_guard<std::mutex> lock(outMutex_);
        sendSerialized(payload);
    } catch (const std::exception& e) {
        spdlog::error("StdioTransport::sendFramedSerialized exception: {}", e.what());
    } catch (...) {
        spdlog::error("StdioTransport::sendFramedSerialized unknown exception");
    }
}

void StdioTransport::sendSerialized(const std::string& payload) {
    // Per MCP spec: always output NDJSON (newline-delimited JSON)
    // regardless of input framing mode. The lastFraming_ variable
    // is only used for input parsing, not output formatting.
    auto& out = std::cout;
    out << payload << "\n";
    out.flush();
}

MessageResult StdioTransport::receive() {
    if (state_.load() != TransportState::Connected) {
        return Error{ErrorCode::NetworkError, "Transport not connected"};
    }
    std::streambuf* inputBuffer = std::cin.rdbuf();
    auto* stringBuffer = dynamic_cast<std::stringbuf*>(inputBuffer);
    constexpr std::size_t kTestingIdleSpinLimit = 200;
    std::size_t idleIterations = 0;

    auto is_ws = [](unsigned char c) {
        return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v';
    };

    auto sanitizeLine = [&](std::string& line) {
        if (!line.empty() && line.back() == '\r')
            line.pop_back();

        // Some clients may send leading whitespace (or whitespace-only keepalive lines).
        auto firstNonWs =
            std::find_if_not(line.begin(), line.end(), [&](unsigned char c) { return is_ws(c); });
        if (firstNonWs == line.end()) {
            line.clear();
        } else if (firstNonWs != line.begin()) {
            line.erase(line.begin(), firstNonWs);
        }

        // Tolerate occasional record separators / BOMs that may prefix JSON.
        if (line.size() >= 3 && static_cast<unsigned char>(line[0]) == 0xEF &&
            static_cast<unsigned char>(line[1]) == 0xBB &&
            static_cast<unsigned char>(line[2]) == 0xBF) {
            line.erase(0, 3);
        }
        while (!line.empty()) {
            unsigned char c = static_cast<unsigned char>(line.front());
            if (c == '{' || c == '[') {
                break;
            }
            if (is_ws(c) || c == 0x1e || c < 0x20) {
                line.erase(0, 1);
                continue;
            }
            break;
        }
    };

    while (state_.load() != TransportState::Closing) {
        // MCP stdio spec: Read NDJSON (newline-delimited JSON)
        std::string line;

        if (stringBuffer) {
            // Tests: avoid blocking forever.
            if (stringBuffer->in_avail() <= 0) {
                if (externalShutdown_ && !*externalShutdown_) {
                    state_.store(TransportState::Closing);
                    return Error{ErrorCode::NetworkError, "External shutdown requested"};
                }
                if (idleIterations++ >= kTestingIdleSpinLimit) {
                    leaveUnlessClosing(TransportState::Disconnected);
                    return Error{ErrorCode::NetworkError, "No stdin data available"};
                }
                std::this_thread::yield();
                continue;
            }
            idleIterations = 0;

            std::istream in(inputBuffer);
            if (!std::getline(in, line)) {
                recordError();
                if (!shouldRetryAfterError()) {
                    leaveUnlessClosing(TransportState::Disconnected);
                    return Error{ErrorCode::NetworkError, "No stdin data available"};
                }
                std::this_thread::yield();
                continue;
            }
        } else {
            // Real stdio: keep it simple and block on getline.
            // Using poll() here is fragile due to iostream buffering differences across platforms.
            if (!std::getline(std::cin, line)) {
                if (externalShutdown_ && !*externalShutdown_) {
                    state_.store(TransportState::Closing);
                    return Error{ErrorCode::NetworkError, "External shutdown requested"};
                }

                if (std::cin.eof()) {
                    spdlog::info("StdioTransport: EOF on stdin; treating as client disconnect");
                    leaveUnlessClosing(TransportState::Disconnected);
                    return Error{ErrorCode::NetworkError, "EOF on stdin"};
                }

                // Transient stream failure; clear and retry.
                std::cin.clear();
                continue;
            }
        }

        sanitizeLine(line);
        if (line.empty()) {
            continue;
        }

        spdlog::debug("StdioTransport: Read line: '{}'", line);

        // NDJSON (newline-delimited JSON) - MCP stdio standard format
        // Per MCP spec 2025-06-18: "Messages are delimited by newlines and MUST NOT
        // contain embedded newlines. Implementations SHOULD reject messages that
        // contain embedded newlines."
        if (!line.empty() && (line.front() == '{' || line.front() == '[')) {
            spdlog::debug("StdioTransport: Received NDJSON message (MCP stdio standard)");
            auto parsed = json_utils::parse_json(line);
            if (!parsed) {
                spdlog::error("StdioTransport: Failed to parse JSON: {}", line);
                recordError();
                if (!shouldRetryAfterError())
                    leaveUnlessClosing(TransportState::Error);
                return parsed.error();
            }
            resetErrorCount();
            return parsed.value();
        }

        // If the line doesn't start with '{' or '[', it's not valid NDJSON
        spdlog::error("StdioTransport: Invalid message format (expected NDJSON): {}", line);
        recordError();
        if (!shouldRetryAfterError())
            leaveUnlessClosing(TransportState::Error);
        return Error{ErrorCode::InvalidData, "Invalid message format - expected NDJSON"};
    }

    return Error{ErrorCode::NetworkError, "Transport closed during receive"};
}

void StdioTransport::leaveUnlessClosing(TransportState next) noexcept {
    auto current = state_.load();
    while (current != TransportState::Closing && !state_.compare_exchange_weak(current, next)) {
    }
}

bool StdioTransport::shouldRetryAfterError() const noexcept {
    constexpr size_t MAX_CONSECUTIVE_ERRORS = 5;
    return errorCount_.load() < MAX_CONSECUTIVE_ERRORS;
}

void StdioTransport::recordError() noexcept {
    errorCount_.fetch_add(1);
}

void StdioTransport::resetErrorCount() noexcept {
    errorCount_.store(0);
}

} // namespace yams::mcp
