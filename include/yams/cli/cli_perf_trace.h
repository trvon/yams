#pragma once

#include <atomic>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>

namespace yams::cli {

enum class CliPerfTraceMode : std::uint8_t {
    Disabled = 0,
    Text = 1,
    Json = 2,
};

namespace detail {

inline constexpr std::uint8_t kCliPerfTraceUnset = 0;
inline constexpr std::uint8_t kCliPerfTraceDisabled = 1;
inline constexpr std::uint8_t kCliPerfTraceText = 2;
inline constexpr std::uint8_t kCliPerfTraceJson = 3;

inline std::atomic<std::uint8_t>& cliPerfTraceModeCache() noexcept {
    static std::atomic<std::uint8_t> mode{kCliPerfTraceUnset};
    return mode;
}

inline bool asciiEqualsIgnoreCase(std::string_view a, std::string_view b) noexcept {
    if (a.size() != b.size()) {
        return false;
    }
    for (std::size_t i = 0; i < a.size(); ++i) {
        if (std::tolower(static_cast<unsigned char>(a[i])) !=
            std::tolower(static_cast<unsigned char>(b[i]))) {
            return false;
        }
    }
    return true;
}

inline std::uint8_t parseCliPerfTraceEnvValue(const char* raw) noexcept {
    if (raw == nullptr || *raw == '\0') {
        return kCliPerfTraceDisabled;
    }
    const std::string_view value(raw);
    if (asciiEqualsIgnoreCase(value, "json") || asciiEqualsIgnoreCase(value, "jsonl")) {
        return kCliPerfTraceJson;
    }
    if (value == "1" || asciiEqualsIgnoreCase(value, "true") ||
        asciiEqualsIgnoreCase(value, "on") || asciiEqualsIgnoreCase(value, "yes")) {
        return kCliPerfTraceText;
    }
    return kCliPerfTraceDisabled;
}

inline void appendJsonEscaped(std::string& out, std::string_view input) {
    for (unsigned char c : input) {
        switch (c) {
            case '"':
                out += "\\\"";
                break;
            case '\\':
                out += "\\\\";
                break;
            case '\b':
                out += "\\b";
                break;
            case '\f':
                out += "\\f";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            case '\t':
                out += "\\t";
                break;
            default:
                if (c < 0x20) {
                    char buf[7];
                    std::snprintf(buf, sizeof(buf), "\\u%04x", static_cast<unsigned>(c));
                    out += buf;
                } else {
                    out.push_back(static_cast<char>(c));
                }
                break;
        }
    }
}

} // namespace detail

inline CliPerfTraceMode cli_perf_trace_mode() noexcept {
    auto& cache = detail::cliPerfTraceModeCache();
    std::uint8_t raw = cache.load(std::memory_order_relaxed);
    if (raw == detail::kCliPerfTraceUnset) {
        const char* envVal = std::getenv("YAMS_CLI_PERF_TRACE"); // NOLINT(concurrency-mt-unsafe)
        raw = detail::parseCliPerfTraceEnvValue(envVal);
        cache.store(raw, std::memory_order_relaxed);
    }
    switch (raw) {
        case detail::kCliPerfTraceText:
            return CliPerfTraceMode::Text;
        case detail::kCliPerfTraceJson:
            return CliPerfTraceMode::Json;
        default:
            return CliPerfTraceMode::Disabled;
    }
}

inline bool cli_perf_trace_enabled() noexcept {
    return cli_perf_trace_mode() != CliPerfTraceMode::Disabled;
}

inline void cli_perf_trace_reset_cache_for_test() noexcept {
    detail::cliPerfTraceModeCache().store(detail::kCliPerfTraceUnset, std::memory_order_relaxed);
}

inline std::string cli_perf_trace_format(std::string_view stage, std::chrono::microseconds elapsed,
                                         std::string_view note = {},
                                         CliPerfTraceMode mode = CliPerfTraceMode::Text) {
    if (mode == CliPerfTraceMode::Json) {
        std::string out;
        out.reserve(stage.size() + note.size() + 48);
        out += "{\"stage\":\"";
        detail::appendJsonEscaped(out, stage);
        out += "\",\"elapsed_us\":";
        out += std::to_string(static_cast<long long>(elapsed.count()));
        if (!note.empty()) {
            out += ",\"note\":\"";
            detail::appendJsonEscaped(out, note);
            out += "\"";
        }
        out += "}";
        return out;
    }
    std::string out;
    out.reserve(stage.size() + note.size() + 48);
    out += "[yams-cli-perf] stage=";
    out.append(stage.data(), stage.size());
    out += " elapsed_us=";
    out += std::to_string(static_cast<long long>(elapsed.count()));
    if (!note.empty()) {
        out += " note=";
        out.append(note.data(), note.size());
    }
    return out;
}

inline void cli_perf_trace_to(std::FILE* stream, std::string_view stage,
                              std::chrono::microseconds elapsed, std::string_view note = {}) {
    const auto mode = cli_perf_trace_mode();
    if (mode == CliPerfTraceMode::Disabled || stream == nullptr) {
        return;
    }
    const std::string line = cli_perf_trace_format(stage, elapsed, note, mode);
    std::fprintf(stream, "%.*s\n", static_cast<int>(line.size()), line.data());
    std::fflush(stream);
}

inline void cli_perf_trace(std::string_view stage, std::chrono::microseconds elapsed,
                           std::string_view note = {}) {
    cli_perf_trace_to(stderr, stage, elapsed, note);
}

class CliPerfTraceScope {
public:
    explicit CliPerfTraceScope(std::string_view stage, std::string_view note = {}) noexcept
        : stage_(stage), note_(note), enabled_(cli_perf_trace_enabled()) {
        if (enabled_) {
            start_ = std::chrono::steady_clock::now();
        }
    }

    CliPerfTraceScope(const CliPerfTraceScope&) = delete;
    CliPerfTraceScope& operator=(const CliPerfTraceScope&) = delete;

    void setNote(std::string_view note) noexcept { note_ = note; }

    ~CliPerfTraceScope() {
        if (enabled_) {
            cli_perf_trace(stage_,
                           std::chrono::duration_cast<std::chrono::microseconds>(
                               std::chrono::steady_clock::now() - start_),
                           note_);
        }
    }

private:
    std::string_view stage_;
    std::string_view note_;
    bool enabled_{false};
    std::chrono::steady_clock::time_point start_{};
};

} // namespace yams::cli
