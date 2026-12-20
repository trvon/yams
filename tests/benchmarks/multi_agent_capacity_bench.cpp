// Copyright (c) 2026 YAMS Contributors
// SPDX-License-Identifier: GPL-3.0-or-later
//
// Multi-Agent Concurrency Capacity Benchmark
//
// Sweeps N simultaneous independent agents (default: 1, 4, 8, 16, 32, 64) sharing a single
// yams-daemon instance over Unix socket IPC with a realistic AI coding-agent mix
// (45% search, 20% grep, 15% list, 10% get, 5% status, 5% add).
//
// Reports per concurrency tier:
//   - Total QPS and per-agent QPS
//   - Overall and per-operation p50 / p95 / p99 latency (ms)
//   - Error / busy-rejection rate (%)
//   - Jain's Fairness Index across agents
//   - Daemon memory RSS and admission rejection counters
//   - Highest agent count satisfying the SLO (max_agents_within_slo)

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <numeric>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/io_context.hpp>
#include <yams/daemon/client/daemon_client.h>

namespace {

using Clock = std::chrono::steady_clock;
using json = nlohmann::json;

enum class OpKind : std::size_t {
    Search = 0,
    Grep = 1,
    List = 2,
    Get = 3,
    Status = 4,
    Add = 5,
    Count = 6,
};

constexpr std::array<const char*, static_cast<std::size_t>(OpKind::Count)> kOpNames = {
    "search", "grep", "list", "get", "status", "add",
};

struct Config {
    std::string socketPath;
    std::vector<int> agentTiers{1, 4, 8, 16, 32, 64};
    int durationMs{3000};
    int warmupMs{300};
    double sloP95Ms{100.0};
    double sloMaxErrorPct{1.0};
    int requestTimeoutMs{5000};
    std::string jsonOutputPath;
    bool includeWrites{true};
};

struct PercentileStats {
    std::size_t count{0};
    double p50Ms{0.0};
    double p95Ms{0.0};
    double p99Ms{0.0};
    double maxMs{0.0};
};

PercentileStats computePercentiles(std::vector<double>& samplesMs) {
    PercentileStats out;
    out.count = samplesMs.size();
    if (samplesMs.empty()) {
        return out;
    }
    std::sort(samplesMs.begin(), samplesMs.end());
    auto at = [&](double q) {
        const double idx = q * static_cast<double>(samplesMs.size() - 1);
        return samplesMs[static_cast<std::size_t>(std::llround(idx))];
    };
    out.p50Ms = at(0.50);
    out.p95Ms = at(0.95);
    out.p99Ms = at(0.99);
    out.maxMs = samplesMs.back();
    return out;
}

double jainsFairnessIndex(const std::vector<std::uint64_t>& perAgentOps) {
    if (perAgentOps.empty()) {
        return 1.0;
    }
    double sum = 0.0;
    double sumSq = 0.0;
    for (const auto ops : perAgentOps) {
        const double v = static_cast<double>(ops);
        sum += v;
        sumSq += v * v;
    }
    if (sumSq <= 0.0) {
        return 0.0;
    }
    return (sum * sum) / (static_cast<double>(perAgentOps.size()) * sumSq);
}

std::vector<int> parseCsvInts(std::string_view csv) {
    std::vector<int> out;
    std::size_t start = 0;
    while (start < csv.size()) {
        auto comma = csv.find(',', start);
        if (comma == std::string_view::npos) {
            comma = csv.size();
        }
        const auto token = std::string(csv.substr(start, comma - start));
        if (!token.empty()) {
            const int v = std::stoi(token);
            if (v > 0) {
                out.push_back(v);
            }
        }
        start = comma + 1;
    }
    return out;
}

bool parseArgs(int argc, char** argv, Config& cfg) {
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg(argv[i]);
        auto nextVal = [&](std::string& dst) -> bool {
            if (i + 1 >= argc) {
                std::cerr << "Missing value for " << arg << "\n";
                return false;
            }
            dst = argv[++i];
            return true;
        };
        if (arg == "--socket") {
            if (!nextVal(cfg.socketPath))
                return false;
        } else if (arg == "--agents") {
            std::string raw;
            if (!nextVal(raw))
                return false;
            cfg.agentTiers = parseCsvInts(raw);
        } else if (arg == "--duration-ms") {
            std::string raw;
            if (!nextVal(raw))
                return false;
            cfg.durationMs = std::max(200, std::stoi(raw));
        } else if (arg == "--warmup-ms") {
            std::string raw;
            if (!nextVal(raw))
                return false;
            cfg.warmupMs = std::max(0, std::stoi(raw));
        } else if (arg == "--slo-p95-ms") {
            std::string raw;
            if (!nextVal(raw))
                return false;
            cfg.sloP95Ms = std::stod(raw);
        } else if (arg == "--slo-max-error-pct") {
            std::string raw;
            if (!nextVal(raw))
                return false;
            cfg.sloMaxErrorPct = std::stod(raw);
        } else if (arg == "--timeout-ms") {
            std::string raw;
            if (!nextVal(raw))
                return false;
            cfg.requestTimeoutMs = std::max(250, std::stoi(raw));
        } else if (arg == "--json") {
            if (!nextVal(cfg.jsonOutputPath))
                return false;
        } else if (arg == "--read-only") {
            cfg.includeWrites = false;
        } else if (arg == "--help" || arg == "-h") {
            std::cout << "Usage: multi_agent_capacity_bench --socket <path> [options]\n"
                      << "  --agents <csv>            Agent counts (default: 1,4,8,16,32,64)\n"
                      << "  --duration-ms <ms>        Measurement window per tier (default: 3000)\n"
                      << "  --warmup-ms <ms>          Warmup window per tier (default: 300)\n"
                      << "  --slo-p95-ms <ms>         Overall p95 SLO threshold (default: 100)\n"
                      << "  --slo-max-error-pct <pct> Max error/busy rate % (default: 1.0)\n"
                      << "  --timeout-ms <ms>         Per-RPC timeout ms (default: 5000)\n"
                      << "  --read-only               Exclude write (add) ops from mix\n"
                      << "  --json <path>             Write JSON report to path\n";
            std::exit(0);
        } else {
            std::cerr << "Unknown argument: " << arg << "\n";
            return false;
        }
    }
    if (cfg.socketPath.empty()) {
        std::cerr << "Error: --socket <path> is required\n";
        return false;
    }
    if (cfg.agentTiers.empty()) {
        std::cerr << "Error: --agents must contain at least one positive integer\n";
        return false;
    }
    return true;
}

OpKind pickOp(std::uint64_t seq, bool includeWrites) {
    const auto bucket = seq % 20;
    if (bucket < 9)
        return OpKind::Search; // 45%
    if (bucket < 13)
        return OpKind::Grep; // 20%
    if (bucket < 16)
        return OpKind::List; // 15%
    if (bucket < 18)
        return OpKind::Get; // 10%
    if (bucket == 18 || !includeWrites)
        return OpKind::Status; // 5% (or 10% read-only)
    return OpKind::Add;        // 5%
}

struct AgentResult {
    std::uint64_t completed{0};
    std::uint64_t errors{0};
    std::uint64_t busyRejects{0};
    std::array<std::vector<double>, static_cast<std::size_t>(OpKind::Count)> latenciesMs;
};

yams::daemon::ClientConfig makeClientConfig(const Config& cfg) {
    yams::daemon::ClientConfig cc;
    cc.socketPath = cfg.socketPath;
    // Leave cc.executor unset so AsioConnectionPool uses GlobalIOContext rather than binding
    // the shared socket pool to a short-lived thread-local io_context.
    cc.transportMode = yams::daemon::ClientTransportMode::Socket;
    cc.autoStart = false;
    cc.enableChunkedResponses = false;
    cc.singleUseConnections = false;
    cc.maxRetries = 0;
    cc.connectTimeout = std::chrono::milliseconds(cfg.requestTimeoutMs);
    cc.requestTimeout = std::chrono::milliseconds(cfg.requestTimeoutMs);
    cc.headerTimeout = std::chrono::milliseconds(cfg.requestTimeoutMs);
    cc.bodyTimeout = std::chrono::milliseconds(cfg.requestTimeoutMs);
    return cc;
}

std::vector<std::string> fetchSampleHashes(const Config& cfg) {
    boost::asio::io_context ioc;
    yams::daemon::DaemonClient client(makeClientConfig(cfg));
    client.setStreamingEnabled(false);
    std::vector<std::string> hashes;
    boost::asio::co_spawn(
        ioc,
        [&]() -> boost::asio::awaitable<void> {
            yams::daemon::ListRequest req;
            req.limit = 64;
            auto res = co_await client.list(req);
            if (res) {
                for (const auto& doc : res.value().items) {
                    if (!doc.hash.empty()) {
                        hashes.push_back(doc.hash);
                    }
                }
            } else {
                std::cerr << "[warn] fetchSampleHashes failed: " << res.error().message << "\n";
            }
            client.disconnect();
            co_return;
        },
        boost::asio::detached);
    ioc.run();
    return hashes;
}

std::optional<yams::daemon::StatusResponse> fetchDaemonStatus(const Config& cfg) {
    boost::asio::io_context ioc;
    yams::daemon::DaemonClient client(makeClientConfig(cfg));
    client.setStreamingEnabled(false);
    std::optional<yams::daemon::StatusResponse> out;
    boost::asio::co_spawn(
        ioc,
        [&]() -> boost::asio::awaitable<void> {
            auto res = co_await client.status(false);
            if (res) {
                out = std::move(res.value());
            }
            client.disconnect();
            co_return;
        },
        boost::asio::detached);
    ioc.run();
    return out;
}

struct TierSummary {
    int agents{0};
    double elapsedSec{0.0};
    std::uint64_t totalOps{0};
    std::uint64_t totalErrors{0};
    std::uint64_t totalBusy{0};
    double qps{0.0};
    double perAgentQps{0.0};
    double errorPct{0.0};
    double jainFairness{0.0};
    PercentileStats overall;
    std::array<PercentileStats, static_cast<std::size_t>(OpKind::Count)> byOp;
    double daemonMemoryMb{0.0};
    std::uint64_t daemonRejectedDelta{0};
    bool sloPass{false};
};

TierSummary runTier(const Config& cfg, int numAgents,
                    const std::vector<std::string>& sampleHashes) {
    static const std::array<const char*, 6> kQueries = {
        "SearchEngine",     "metadata repository connection pool",
        "ResourceGovernor", "hybrid search lexical fusion",
        "DaemonClient",     "RequestDispatcher",
    };
    static const std::array<const char*, 4> kGrepPatterns = {
        "ResourceGovernor",
        "SearchEngine",
        "DaemonClient",
        "ConnectionPool",
    };

    const auto statusBefore = fetchDaemonStatus(cfg);
    auto extractRejects =
        [](const std::optional<yams::daemon::StatusResponse>& st) -> std::uint64_t {
        if (!st)
            return 0;
        std::uint64_t total = 0;
        for (const auto& [k, v] : st->requestCounts) {
            if (k.find("rejected") != std::string::npos) {
                total += v;
            }
        }
        return total;
    };
    const auto rejectsBefore = extractRejects(statusBefore);

    std::atomic<int> readyCount{0};
    std::atomic<bool> go{false};
    std::atomic<bool> measureActive{false};
    std::atomic<bool> stop{false};

    std::vector<AgentResult> agentResults(static_cast<std::size_t>(numAgents));
    std::vector<std::thread> threads;
    threads.reserve(static_cast<std::size_t>(numAgents));

    for (int agentId = 0; agentId < numAgents; ++agentId) {
        threads.emplace_back([&, agentId]() {
            boost::asio::io_context ioc;
            yams::daemon::DaemonClient client(makeClientConfig(cfg));
            client.setStreamingEnabled(false);

            auto& local = agentResults[static_cast<std::size_t>(agentId)];
            for (auto& vec : local.latenciesMs) {
                vec.reserve(512);
            }

            boost::asio::co_spawn(
                ioc,
                [&]() -> boost::asio::awaitable<void> {
                    // Establish persistent connection before barrier so measurement reflects
                    // steady-state concurrent agent traffic.
                    (void)co_await client.status(false);
                    readyCount.fetch_add(1, std::memory_order_release);
                    while (!go.load(std::memory_order_acquire)) {
                        std::this_thread::sleep_for(std::chrono::microseconds(200));
                    }

                    std::uint64_t seq = static_cast<std::uint64_t>(agentId) * 7u;
                    while (!stop.load(std::memory_order_acquire)) {
                        const OpKind op = pickOp(seq++, cfg.includeWrites);
                        const bool recording = measureActive.load(std::memory_order_acquire);
                        const auto t0 = Clock::now();
                        bool ok = false;
                        bool busy = false;

                        switch (op) {
                            case OpKind::Search: {
                                yams::daemon::SearchRequest req;
                                req.query = kQueries[seq % kQueries.size()];
                                req.limit = 10;
                                req.searchType = "keyword";
                                auto r = co_await client.unarySearch(req);
                                ok = r.has_value();
                                if (!ok && (r.error().code == yams::ErrorCode::ResourceBusy ||
                                            r.error().code == yams::ErrorCode::RateLimited)) {
                                    busy = true;
                                }
                                break;
                            }
                            case OpKind::Grep: {
                                yams::daemon::GrepRequest req;
                                req.pattern = kGrepPatterns[seq % kGrepPatterns.size()];
                                req.resultLimit = 20;
                                auto r = co_await client.grep(req);
                                ok = r.has_value();
                                if (!ok && (r.error().code == yams::ErrorCode::ResourceBusy ||
                                            r.error().code == yams::ErrorCode::RateLimited)) {
                                    busy = true;
                                }
                                break;
                            }
                            case OpKind::List: {
                                yams::daemon::ListRequest req;
                                req.limit = 20;
                                auto r = co_await client.list(req);
                                ok = r.has_value();
                                if (!ok && (r.error().code == yams::ErrorCode::ResourceBusy ||
                                            r.error().code == yams::ErrorCode::RateLimited)) {
                                    busy = true;
                                }
                                break;
                            }
                            case OpKind::Get: {
                                if (!sampleHashes.empty()) {
                                    yams::daemon::GetRequest req;
                                    req.hash = sampleHashes[seq % sampleHashes.size()];
                                    req.includeContent = true;
                                    auto r = co_await client.get(req);
                                    ok = r.has_value();
                                    if (!ok && (r.error().code == yams::ErrorCode::ResourceBusy ||
                                                r.error().code == yams::ErrorCode::RateLimited)) {
                                        busy = true;
                                    }
                                } else {
                                    auto r = co_await client.status(false);
                                    ok = r.has_value();
                                }
                                break;
                            }
                            case OpKind::Status: {
                                auto r = co_await client.status(false);
                                ok = r.has_value();
                                break;
                            }
                            case OpKind::Add: {
                                yams::daemon::AddDocumentRequest req;
                                req.name = "agent_" + std::to_string(agentId) + "_" +
                                           std::to_string(seq) + ".txt";
                                req.content = "Multi-agent benchmark note from agent " +
                                              std::to_string(agentId) +
                                              " seq=" + std::to_string(seq) +
                                              " SearchEngine ResourceGovernor";
                                req.tags = {"bench-agent"};
                                auto r = co_await client.call(req);
                                ok = r.has_value();
                                if (!ok && (r.error().code == yams::ErrorCode::ResourceBusy ||
                                            r.error().code == yams::ErrorCode::RateLimited)) {
                                    busy = true;
                                }
                                break;
                            }
                            case OpKind::Count:
                                break;
                        }

                        const double ms =
                            std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
                        if (recording) {
                            if (ok) {
                                ++local.completed;
                                local.latenciesMs[static_cast<std::size_t>(op)].push_back(ms);
                            } else {
                                ++local.errors;
                                if (busy) {
                                    ++local.busyRejects;
                                }
                            }
                        }
                    }
                    client.disconnect();
                    co_return;
                },
                boost::asio::detached);
            ioc.run();
        });
    }

    const auto readyDeadline = Clock::now() + std::chrono::seconds(15);
    while (readyCount.load(std::memory_order_acquire) < numAgents && Clock::now() < readyDeadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    go.store(true, std::memory_order_release);
    if (cfg.warmupMs > 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(cfg.warmupMs));
    }

    const auto tStart = Clock::now();
    measureActive.store(true, std::memory_order_release);
    std::this_thread::sleep_for(std::chrono::milliseconds(cfg.durationMs));
    measureActive.store(false, std::memory_order_release);
    stop.store(true, std::memory_order_release);
    const double elapsedSec = std::chrono::duration<double>(Clock::now() - tStart).count();

    for (auto& t : threads) {
        t.join();
    }

    const auto statusAfter = fetchDaemonStatus(cfg);
    const auto rejectsAfter = extractRejects(statusAfter);

    TierSummary summary;
    summary.agents = numAgents;
    summary.elapsedSec = elapsedSec;
    summary.daemonMemoryMb = statusAfter ? statusAfter->memoryUsageMb : 0.0;
    summary.daemonRejectedDelta =
        rejectsAfter >= rejectsBefore ? (rejectsAfter - rejectsBefore) : 0;

    std::vector<std::uint64_t> perAgentOps;
    perAgentOps.reserve(static_cast<std::size_t>(numAgents));
    std::vector<double> allSamples;
    std::array<std::vector<double>, static_cast<std::size_t>(OpKind::Count)> opSamples;

    for (const auto& local : agentResults) {
        summary.totalOps += local.completed;
        summary.totalErrors += local.errors;
        summary.totalBusy += local.busyRejects;
        perAgentOps.push_back(local.completed);
        for (std::size_t k = 0; k < static_cast<std::size_t>(OpKind::Count); ++k) {
            opSamples[k].insert(opSamples[k].end(), local.latenciesMs[k].begin(),
                                local.latenciesMs[k].end());
            allSamples.insert(allSamples.end(), local.latenciesMs[k].begin(),
                              local.latenciesMs[k].end());
        }
    }

    summary.overall = computePercentiles(allSamples);
    for (std::size_t k = 0; k < static_cast<std::size_t>(OpKind::Count); ++k) {
        summary.byOp[k] = computePercentiles(opSamples[k]);
    }
    summary.qps = elapsedSec > 0.0 ? static_cast<double>(summary.totalOps) / elapsedSec : 0.0;
    summary.perAgentQps = summary.qps / static_cast<double>(numAgents);
    const auto totalAttempts = summary.totalOps + summary.totalErrors;
    summary.errorPct = totalAttempts > 0 ? (100.0 * static_cast<double>(summary.totalErrors) /
                                            static_cast<double>(totalAttempts))
                                         : 100.0;
    summary.jainFairness = jainsFairnessIndex(perAgentOps);
    summary.sloPass = (summary.totalOps > 0) && (summary.errorPct <= cfg.sloMaxErrorPct) &&
                      (summary.overall.p95Ms <= cfg.sloP95Ms);
    return summary;
}

} // namespace

int main(int argc, char** argv) {
    spdlog::set_level(spdlog::level::warn);
    Config cfg;
    if (!parseArgs(argc, argv, cfg)) {
        return 2;
    }

    const auto sampleHashes = fetchSampleHashes(cfg);
    std::vector<TierSummary> tiers;
    tiers.reserve(cfg.agentTiers.size());

    std::cout << "Multi-Agent Capacity Benchmark (socket=" << cfg.socketPath
              << ", sample_hashes=" << sampleHashes.size() << ", duration_ms=" << cfg.durationMs
              << ", slo_p95_ms=" << cfg.sloP95Ms << ", slo_max_err=" << cfg.sloMaxErrorPct
              << "%)\n\n";
    std::cout << std::left << std::setw(8) << "Agents" << std::right << std::setw(10) << "QPS"
              << std::setw(10) << "p50(ms)" << std::setw(10) << "p95(ms)" << std::setw(10)
              << "p99(ms)" << std::setw(12) << "srch_p95" << std::setw(12) << "grep_p95"
              << std::setw(12) << "list_p95" << std::setw(9) << "err%" << std::setw(8) << "Jain"
              << std::setw(9) << "RSS_MB" << std::setw(7) << "SLO" << "\n";
    std::cout << std::string(117, '-') << "\n";

    int maxAgentsWithinSlo = 0;
    for (const int n : cfg.agentTiers) {
        auto tier = runTier(cfg, n, sampleHashes);
        if (tier.sloPass) {
            maxAgentsWithinSlo = std::max(maxAgentsWithinSlo, n);
        }
        std::cout << std::fixed << std::setprecision(1) << std::left << std::setw(8) << tier.agents
                  << std::right << std::setw(10) << tier.qps << std::setw(10) << tier.overall.p50Ms
                  << std::setw(10) << tier.overall.p95Ms << std::setw(10) << tier.overall.p99Ms
                  << std::setw(12) << tier.byOp[static_cast<std::size_t>(OpKind::Search)].p95Ms
                  << std::setw(12) << tier.byOp[static_cast<std::size_t>(OpKind::Grep)].p95Ms
                  << std::setw(12) << tier.byOp[static_cast<std::size_t>(OpKind::List)].p95Ms
                  << std::setw(9) << std::setprecision(2) << tier.errorPct << std::setw(8)
                  << std::setprecision(3) << tier.jainFairness << std::setw(9)
                  << std::setprecision(1) << tier.daemonMemoryMb << std::setw(7)
                  << (tier.sloPass ? "PASS" : "FAIL") << "\n"
                  << std::flush;
        tiers.push_back(std::move(tier));
    }

    std::cout << "\nmax_agents_within_slo=" << maxAgentsWithinSlo << "\n";

    if (!cfg.jsonOutputPath.empty()) {
        json report;
        report["socket"] = cfg.socketPath;
        report["duration_ms"] = cfg.durationMs;
        report["slo_p95_ms"] = cfg.sloP95Ms;
        report["slo_max_error_pct"] = cfg.sloMaxErrorPct;
        report["max_agents_within_slo"] = maxAgentsWithinSlo;
        report["tiers"] = json::array();
        for (const auto& t : tiers) {
            json tj;
            tj["agents"] = t.agents;
            tj["total_ops"] = t.totalOps;
            tj["total_errors"] = t.totalErrors;
            tj["total_busy"] = t.totalBusy;
            tj["qps"] = t.qps;
            tj["per_agent_qps"] = t.perAgentQps;
            tj["error_pct"] = t.errorPct;
            tj["jain_fairness"] = t.jainFairness;
            tj["daemon_memory_mb"] = t.daemonMemoryMb;
            tj["daemon_rejected_delta"] = t.daemonRejectedDelta;
            tj["slo_pass"] = t.sloPass;
            tj["overall"] = {{"count", t.overall.count},
                             {"p50_ms", t.overall.p50Ms},
                             {"p95_ms", t.overall.p95Ms},
                             {"p99_ms", t.overall.p99Ms},
                             {"max_ms", t.overall.maxMs}};
            json byOp;
            for (std::size_t k = 0; k < static_cast<std::size_t>(OpKind::Count); ++k) {
                byOp[kOpNames[k]] = {{"count", t.byOp[k].count},
                                     {"p50_ms", t.byOp[k].p50Ms},
                                     {"p95_ms", t.byOp[k].p95Ms},
                                     {"p99_ms", t.byOp[k].p99Ms},
                                     {"max_ms", t.byOp[k].maxMs}};
            }
            tj["by_op"] = std::move(byOp);
            report["tiers"].push_back(std::move(tj));
        }
        std::ofstream fout(cfg.jsonOutputPath);
        fout << report.dump(2) << "\n";
    }
    return 0;
}
