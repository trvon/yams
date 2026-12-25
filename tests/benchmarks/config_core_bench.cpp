// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
//
// Benchmark: Base config TOML parsing, runtime path resolution,
// daemon ConfigResolver policy resolution, and applyRuntimeTuning.

#include <yams/config/config_helpers.h>
#include <yams/daemon/components/ConfigResolver.h>
#include <yams/daemon/daemon.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <string>
#include <string_view>

namespace {

using Clock = std::chrono::steady_clock;
namespace fs = std::filesystem;
using yams::daemon::ConfigResolver;

std::uint64_t fnvMix(std::uint64_t h, std::uint64_t v) noexcept {
    h ^= v;
    h *= 1099511628211ULL;
    return h;
}

std::uint64_t fnvStr(std::uint64_t h, std::string_view s) noexcept {
    for (unsigned char c : s) {
        h ^= c;
        h *= 1099511628211ULL;
    }
    return h;
}

std::string makeSampleConfigToml(const fs::path& dataDir, const fs::path& sockPath) {
    return "# YAMS benchmark config\n"
           "config_version = 3\n\n"
           "[core]\n"
           "data_dir = \"" +
           dataDir.string() +
           "\"\n"
           "compression = \"zstd\"\n\n"
           "[daemon]\n"
           "socket_path = \"" +
           sockPath.string() +
           "\"\n"
           "pid_file = \"" +
           (dataDir / "yams-daemon.pid").string() +
           "\"\n"
           "log_level = \"info\"\n"
           "max_connections = 64\n\n"
           "[tuning]\n"
           "profile = \"balanced\"\n"
           "worker_poll_ms = 50\n"
           "backpressure_read_pause_ms = 15\n"
           "pool_min_size_ipc = 2\n"
           "pool_max_size_ipc = 16\n"
           "pool_min_size_ipc_io = 2\n"
           "pool_max_size_ipc_io = 16\n"
           "post_ingest_queue_max = 2000\n"
           "ipc_timeout_ms = 5000\n"
           "stream_chunk_timeout_ms = 3000\n"
           "model_evict_warning_threshold = 0.65\n"
           "model_evict_critical_threshold = 0.80\n"
           "model_evict_emergency_threshold = 0.92\n\n"
           "[tuning.resource_governor]\n"
           "enabled = true\n"
           "memory_warning_pct = 75.0\n"
           "memory_critical_pct = 88.0\n"
           "memory_emergency_pct = 94.0\n"
           "memory_hysteresis_ms = 500\n\n"
           "[embeddings]\n"
           "backend = \"auto\"\n"
           "preferred_model = \"all-MiniLM-L6-v2\"\n"
           "embedding_dim = 384\n"
           "chunk_min_chars = 200\n"
           "chunk_target_chars = 800\n"
           "chunk_max_chars = 1600\n"
           "selection_mode = \"ranked\"\n\n"
           "[search.topology]\n"
           "mode = \"hybrid_assist\"\n"
           "engine = \"connected\"\n"
           "max_clusters = 8\n"
           "max_docs = 64\n"
           "medoid_boost = 0.05\n"
           "bridge_boost = 0.03\n"
           "routed_base_multiplier = 1.15\n"
           "enable_tuner = false\n\n"
           "[search.simeon]\n"
           "encoder_dim = 256\n"
           "bm25_k1 = 1.2\n"
           "bm25_b = 0.75\n\n"
           "[query_log]\n"
           "enabled = false\n"
           "sample_rate = 0.1\n\n"
           "[write_coordinator]\n"
           "max_batch_size = 64\n"
           "flush_interval_ms = 25\n";
}

} // namespace

int main(int argc, char** argv) {
    int scale = 1;
    for (int i = 1; i < argc; ++i) {
        if (std::string_view(argv[i]) == "--scale" && i + 1 < argc) {
            scale = std::max(1, std::stoi(argv[++i]));
        }
    }

    const fs::path tmpDir = fs::temp_directory_path() / "yams_config_core_bench";
    std::error_code ec;
    fs::remove_all(tmpDir, ec);
    fs::create_directories(tmpDir / "data", ec);
    const fs::path cfgPath = tmpDir / "config.toml";
    const fs::path sockPath = tmpDir / "yams-daemon.sock";
    {
        std::ofstream ofs(cfgPath, std::ios::binary | std::ios::trunc);
        ofs << makeSampleConfigToml(tmpDir / "data", sockPath);
    }

    const auto prevCfg = yams::config::getenv_optional("YAMS_CONFIG");
    (void)yams::config::set_environment("YAMS_CONFIG", cfgPath.c_str());

    const int kParseIters = 1500 * scale;
    const int kRuntimePathsIters = 800 * scale;
    const int kPoliciesIters = 400 * scale;
    const int kApplyTuningIters = 1500 * scale;

    // Prepare ConfigSections for applyRuntimeTuning
    const auto flat = yams::config::parse_simple_toml(cfgPath);
    ConfigResolver::ConfigSections sections;
    for (const auto& [k, v] : flat) {
        const auto dot = k.rfind('.');
        if (dot == std::string::npos) {
            sections[""][k] = v;
        } else {
            sections[k.substr(0, dot)][k.substr(dot + 1)] = v;
        }
    }

    // Compute oracle
    std::uint64_t oracle = 14695981039346656037ULL;
    oracle = fnvMix(oracle, flat.size());
    for (const auto& [k, v] : flat) {
        oracle = fnvStr(fnvStr(oracle, k), v);
    }
    {
        yams::config::RuntimePathOverrides opts;
        opts.configFile = cfgPath;
        const auto rpRes = yams::config::resolve_runtime_paths(opts);
        if (rpRes) {
            const auto& rp = rpRes.value();
            oracle = fnvStr(oracle, rp.dataDir.value.string());
            oracle = fnvStr(oracle, rp.socketPath.value.string());
            oracle = fnvStr(oracle, rp.pidFile.value.string());
        }
    }
    {
        const auto tr = ConfigResolver::resolveTopologyRoutingPolicy();
        const auto te = ConfigResolver::resolveTopologyEnginePolicy();
        const auto tt = ConfigResolver::resolveTopologyTunerPolicy();
        const auto ql = ConfigResolver::resolveQueryLogPolicy();
        const auto wc = ConfigResolver::resolveWriteCoordinatorTuning();
        const auto es = ConfigResolver::resolveEmbeddingSelectionPolicy();
        const auto ecPol = ConfigResolver::resolveEmbeddingChunkingPolicy();
        oracle = fnvMix(oracle, tr.maxClusters.value_or(0));
        oracle = fnvMix(oracle, tr.maxDocs.value_or(0));
        oracle = fnvStr(oracle, te.engine.value_or(""));
        oracle = fnvMix(oracle, tt.enabled ? 1 : 0);
        oracle = fnvMix(oracle, ql.enabled ? 1 : 0);
        oracle = fnvMix(oracle, wc.kgDedupMaxEdges.value_or(0));
        oracle = fnvMix(oracle, es.maxChunksPerDoc);
        oracle = fnvMix(oracle, ecPol.config.target_chunk_size);
    }

    std::size_t sink = 0;

    // 1. parse_simple_toml
    auto t0 = Clock::now();
    for (int i = 0; i < kParseIters; ++i) {
        const auto m = yams::config::parse_simple_toml(cfgPath);
        sink += m.size();
    }
    auto t1 = Clock::now();
    const double parseUs = std::chrono::duration<double, std::micro>(t1 - t0).count() / kParseIters;

    // 2. resolve_runtime_paths
    yams::config::RuntimePathOverrides rpOpts;
    rpOpts.configFile = cfgPath;
    t0 = Clock::now();
    for (int i = 0; i < kRuntimePathsIters; ++i) {
        const auto rp = yams::config::resolve_runtime_paths(rpOpts);
        if (rp) {
            sink += rp.value().dataDir.value.native().size() +
                    rp.value().socketPath.value.native().size();
        }
    }
    t1 = Clock::now();
    const double rpUs =
        std::chrono::duration<double, std::micro>(t1 - t0).count() / kRuntimePathsIters;

    // 3. resolve_daemon_policies (9 ConfigResolver policy calls)
    t0 = Clock::now();
    for (int i = 0; i < kPoliciesIters; ++i) {
        sink += ConfigResolver::resolveTopologyRoutingPolicy().maxDocs.value_or(0);
        sink += ConfigResolver::resolveTopologyEnginePolicy().engine.value_or("").size();
        sink += ConfigResolver::resolveTopologyTunerPolicy().enabled ? 1 : 0;
        sink += ConfigResolver::resolveQueryLogPolicy().enabled ? 1 : 0;
        sink += ConfigResolver::resolveWriteCoordinatorTuning().kgDedupMaxEdges.value_or(0);
        sink += ConfigResolver::resolveEmbeddingSelectionPolicy().maxChunksPerDoc;
        sink += ConfigResolver::resolveEmbeddingChunkingPolicy().config.target_chunk_size;
        sink += ConfigResolver::resolveSimeonEncoderPolicy().outputDim.value_or(0);
        sink += ConfigResolver::resolveSimeonBm25Policy().maxCorpusDocs.value_or(0);
    }
    t1 = Clock::now();
    const double policiesUs =
        std::chrono::duration<double, std::micro>(t1 - t0).count() / kPoliciesIters;

    // 4. apply_runtime_tuning
    yams::daemon::TuningConfig baseTuning;
    t0 = Clock::now();
    for (int i = 0; i < kApplyTuningIters; ++i) {
        const auto tc = ConfigResolver::applyRuntimeTuning(sections, baseTuning);
        sink += tc.postIngestCapacity + tc.targetCpuPercent;
    }
    t1 = Clock::now();
    const double tuningUs =
        std::chrono::duration<double, std::micro>(t1 - t0).count() / kApplyTuningIters;

    (void)yams::config::set_environment("YAMS_CONFIG", prevCfg ? prevCfg->c_str() : nullptr);
    fs::remove_all(tmpDir, ec);

    std::cout << std::fixed << std::setprecision(4);
    std::cout << "oracle=" << std::hex << oracle << std::dec << "\n";
    std::cout << "parse_simple_toml_us_per_op=" << parseUs << "\n";
    std::cout << "resolve_runtime_paths_us_per_op=" << rpUs << "\n";
    std::cout << "resolve_daemon_policies_us_per_op=" << policiesUs << "\n";
    std::cout << "apply_runtime_tuning_us_per_op=" << tuningUs << "\n";
    std::cout << "sink=" << sink << "\n";
    return 0;
}
