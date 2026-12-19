#include <catch2/catch_test_macros.hpp>

#include <cstdio>
#include <cstdlib>
#include <string>

#include <nlohmann/json.hpp>
#include <yams/cli/cli_perf_trace.h>
#include <yams/config/config_helpers.h>

namespace {

class ScopedPerfEnv {
public:
    explicit ScopedPerfEnv(const char* value) {
        if (const auto cur = yams::config::getenv_optional("YAMS_CLI_PERF_TRACE");
            cur.has_value()) {
            hadOld_ = true;
            oldValue_ = *cur;
        }
        set(value);
        yams::cli::cli_perf_trace_reset_cache_for_test();
    }

    ~ScopedPerfEnv() {
        if (hadOld_) {
            set(oldValue_.c_str());
        } else {
            set(nullptr);
        }
        yams::cli::cli_perf_trace_reset_cache_for_test();
    }

    void setWithoutReset(const char* value) { set(value); }

private:
    static void set(const char* value) {
#ifdef _WIN32
        _putenv_s("YAMS_CLI_PERF_TRACE", value ? value : "");
#else
        if (value == nullptr) {
            ::unsetenv("YAMS_CLI_PERF_TRACE");
        } else {
            ::setenv("YAMS_CLI_PERF_TRACE", value, 1);
        }
#endif
    }

    bool hadOld_{false};
    std::string oldValue_;
};

std::string readTempFile(std::FILE* fp) {
    std::rewind(fp);
    std::string out;
    char buf[256];
    while (const std::size_t n = std::fread(buf, 1, sizeof(buf), fp)) {
        out.append(buf, n);
    }
    return out;
}

} // namespace

TEST_CASE("cli_perf_trace parses disabled, text, and json modes", "[cli][perf_trace]") {
    {
        ScopedPerfEnv env(nullptr);
        CHECK(yams::cli::cli_perf_trace_mode() == yams::cli::CliPerfTraceMode::Disabled);
        CHECK_FALSE(yams::cli::cli_perf_trace_enabled());
    }
    {
        ScopedPerfEnv env("0");
        CHECK(yams::cli::cli_perf_trace_mode() == yams::cli::CliPerfTraceMode::Disabled);
        CHECK_FALSE(yams::cli::cli_perf_trace_enabled());
    }
    for (const char* val : {"1", "true", "TRUE", "on", "Yes"}) {
        ScopedPerfEnv env(val);
        CHECK(yams::cli::cli_perf_trace_mode() == yams::cli::CliPerfTraceMode::Text);
        CHECK(yams::cli::cli_perf_trace_enabled());
    }
    for (const char* val : {"json", "JSON", "jsonl", "JsonL"}) {
        ScopedPerfEnv env(val);
        CHECK(yams::cli::cli_perf_trace_mode() == yams::cli::CliPerfTraceMode::Json);
        CHECK(yams::cli::cli_perf_trace_enabled());
    }
}

TEST_CASE("cli_perf_trace caches environment mode until reset", "[cli][perf_trace]") {
    ScopedPerfEnv env("0");
    REQUIRE_FALSE(yams::cli::cli_perf_trace_enabled());

    env.setWithoutReset("1");
    CHECK_FALSE(yams::cli::cli_perf_trace_enabled());

    yams::cli::cli_perf_trace_reset_cache_for_test();
    CHECK(yams::cli::cli_perf_trace_enabled());
    CHECK(yams::cli::cli_perf_trace_mode() == yams::cli::CliPerfTraceMode::Text);
}

TEST_CASE("cli_perf_trace formats text and JSONL lines with escaping", "[cli][perf_trace]") {
    const auto textPlain =
        yams::cli::cli_perf_trace_format("search.daemon_call", std::chrono::microseconds{4210}, {},
                                         yams::cli::CliPerfTraceMode::Text);
    CHECK(textPlain == "[yams-cli-perf] stage=search.daemon_call elapsed_us=4210");

    const auto textNote = yams::cli::cli_perf_trace_format(
        "search.render", std::chrono::microseconds{125}, "ok", yams::cli::CliPerfTraceMode::Text);
    CHECK(textNote == "[yams-cli-perf] stage=search.render elapsed_us=125 note=ok");

    const auto jsonLine = yams::cli::cli_perf_trace_format(
        "cli.parse", std::chrono::microseconds{99}, "quote:\"slash\\line\n",
        yams::cli::CliPerfTraceMode::Json);
    const auto parsed = nlohmann::json::parse(jsonLine);
    CHECK(parsed["stage"] == "cli.parse");
    CHECK(parsed["elapsed_us"] == 99);
    CHECK(parsed["note"] == "quote:\"slash\\line\n");
}

TEST_CASE("cli_perf_trace_to emits nothing when disabled and emits line when enabled",
          "[cli][perf_trace]") {
    std::FILE* fp = std::tmpfile();
    REQUIRE(fp != nullptr);

    {
        ScopedPerfEnv env("0");
        yams::cli::cli_perf_trace_to(fp, "cli.disabled", std::chrono::microseconds{10}, "noop");
        CHECK(readTempFile(fp).empty());
    }
    {
        ScopedPerfEnv env("json");
        yams::cli::cli_perf_trace_to(fp, "list.daemon_call", std::chrono::microseconds{777}, "ok");
        const auto output = readTempFile(fp);
        REQUIRE_FALSE(output.empty());
        const auto parsed = nlohmann::json::parse(output);
        CHECK(parsed["stage"] == "list.daemon_call");
        CHECK(parsed["elapsed_us"] == 777);
        CHECK(parsed["note"] == "ok");
    }

    std::fclose(fp);
}
