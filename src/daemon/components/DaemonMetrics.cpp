#include <algorithm>
#include <cmath>
#include <cstdlib>
#include <filesystem>
#include <yams/config/detail/config_parse_utils.h>
#if !defined(_WIN32) && !defined(__APPLE__)
#include <fstream>
#include <iterator> // NOLINT(misc-include-cleaner) -- used by the POSIX /proc probes below.
#endif
#include <iomanip>
#include <sstream>
#ifndef _WIN32
#include <sys/statvfs.h>
#else
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN 1
#endif
#ifndef NOMINMAX
#define NOMINMAX 1
#endif
#include <Windows.h>

#include <Psapi.h>
#endif
// pi-lens-ignore: fatal error
#include <boost/asio/as_tuple.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <yams/api/content_store.h>
#include <yams/app/services/session_service.hpp>
#include <yams/daemon/components/admission_control.h>
#include <yams/daemon/components/CheckpointManager.h>
#include <yams/daemon/components/DaemonLifecycleFsm.h>
#include <yams/daemon/components/DaemonMetrics.h>
#include <yams/daemon/components/dispatch_utils.hpp>
#include <yams/daemon/components/InternalEventBus.h>
#include <yams/daemon/components/ResourceGovernor.h>
#include <yams/daemon/components/SearchComponent.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/SocketServer.h>
#include <yams/daemon/components/StateComponent.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/components/TuningSnapshot.h>
#include <yams/daemon/components/VectorIndexCoordinator.h>
#include <yams/daemon/components/WorkCoordinator.h>
#include <yams/daemon/ipc/fsm_metrics_registry.h>
#include <yams/daemon/ipc/mux_metrics_registry.h>
#include <yams/daemon/ipc/stream_metrics_registry.h>
#include <yams/daemon/metric_keys.h>
#include <yams/daemon/resource/OnnxConcurrencyRegistry.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/search/search_engine.h>
#include <yams/search/search_tuner.h>
#include <yams/storage/disk_pressure.h>
#include <yams/vector/embedding_generator.h>
#include <yams/vector/vector_database.h>
#include <yams/profiling.h>
#include <yams/version.hpp>
#ifdef __unix__
#include <sys/stat.h>
#endif

#ifdef __APPLE__
#include <unistd.h>
#include <mach/mach.h>
#include <malloc/malloc.h>
#endif

namespace yams::daemon {

std::uint64_t sampleProcessPssKb(PssSampleState& state, std::chrono::steady_clock::time_point now,
                                 std::chrono::milliseconds ttl,
                                 const std::function<std::uint64_t()>& readPss) {
    const bool never = state.lastAt.time_since_epoch().count() == 0;
    const bool due = never || now < state.lastAt || (now - state.lastAt) >= ttl;
    if (due) {
        state.lastKb = readPss();
        state.lastAt = now;
    }
    return state.lastKb;
}

std::chrono::milliseconds pssSampleTtl(bool daemonIdle) noexcept {
    return std::chrono::milliseconds(daemonIdle ? 10000 : 5000);
}

std::uint64_t computePhysicalWalkTtl(std::uint64_t lastDurationMs) noexcept {
    constexpr std::uint64_t kMinTtlMs = 60'000;
    constexpr std::uint64_t kMaxTtlMs = 1'800'000;
    constexpr std::uint64_t kAmplifier = 10;
    if (lastDurationMs == 0) {
        return kMinTtlMs;
    }
    const std::uint64_t scaled =
        (lastDurationMs > kMaxTtlMs / kAmplifier) ? kMaxTtlMs : lastDurationMs * kAmplifier;
    return std::clamp(scaled, kMinTtlMs, kMaxTtlMs);
}

std::uint64_t storageTreeFingerprint(const std::filesystem::path& root) noexcept {
    namespace fs = std::filesystem;
    std::uint64_t fingerprint = 0;
    std::error_code ec;
    const auto mix = [&fingerprint](const fs::path& path, fs::file_time_type mtime) {
        std::uint64_t h = std::hash<std::string>{}(path.string());
        h ^= static_cast<std::uint64_t>(mtime.time_since_epoch().count()) + 0x9e3779b97f4a7c15ULL +
             (h << 6) + (h >> 2);
        // Order-independent: directory iteration order is unspecified.
        fingerprint += h * 0xff51afd7ed558ccdULL;
    };
    // Any probe error returns 0, which forces the full walk: a partial fingerprint could
    // repeat and make stale totals look current.
    try {
        const auto rootTime = fs::last_write_time(root, ec);
        if (ec) {
            return 0;
        }
        mix(root, rootTime);
        fs::directory_iterator children(root, ec);
        if (ec) {
            return 0;
        }
        for (const auto& child : children) {
            const bool childIsDir = child.is_directory(ec);
            if (ec) {
                return 0;
            }
            if (!childIsDir) {
                continue;
            }
            // Ask the directory itself: Windows serves cached directory_entry times from the
            // parent index, which NTFS updates lazily, so a new object would not change them.
            const auto childTime = fs::last_write_time(child.path(), ec);
            if (ec) {
                return 0;
            }
            mix(child.path(), childTime);
            fs::directory_iterator shards(child.path(), ec);
            if (ec) {
                return 0;
            }
            for (const auto& shard : shards) {
                const bool shardIsDir = shard.is_directory(ec);
                if (ec) {
                    return 0;
                }
                if (!shardIsDir) {
                    continue;
                }
                const auto shardTime = fs::last_write_time(shard.path(), ec);
                if (ec) {
                    return 0;
                }
                mix(shard.path(), shardTime);
            }
        }
    } catch (...) {
        return 0; // iteration errors throw from operator++
    }
    // 0 means "no fingerprint"; never return it for an existing tree.
    return fingerprint == 0 ? 1 : fingerprint;
}

namespace {

// Logs snapshot sections that take more than a few milliseconds so the per-iteration cost
// of the metrics polling loop can be attributed. Two steady_clock reads per section.
class SnapshotSectionTimer {
public:
    explicit SnapshotSectionTimer(const char* name) noexcept
        : name_(name), start_(std::chrono::steady_clock::now()) {}
    ~SnapshotSectionTimer() {
        const auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                            std::chrono::steady_clock::now() - start_)
                            .count();
        if (us >= kWarnUs) {
            spdlog::debug("[DaemonMetrics] snapshot section {} took {:.1f} ms", name_,
                          static_cast<double>(us) / 1000.0);
        }
    }
    SnapshotSectionTimer(const SnapshotSectionTimer&) = delete;
    SnapshotSectionTimer& operator=(const SnapshotSectionTimer&) = delete;

private:
    static constexpr long long kWarnUs = 2000;
    const char* name_;
    std::chrono::steady_clock::time_point start_;
};

std::uint64_t queryVolumeUsedBytes(const std::filesystem::path& path) noexcept {
    if (path.empty())
        return 0;
#ifndef _WIN32
    struct statvfs vfs{};
    if (::statvfs(path.c_str(), &vfs) != 0)
        return 0;
    const std::uint64_t blockSize =
        vfs.f_frsize != 0 ? vfs.f_frsize : static_cast<std::uint64_t>(vfs.f_bsize);
    if (blockSize == 0 || vfs.f_blocks == 0)
        return 0;
    const std::uint64_t totalBlocks = vfs.f_blocks;
    const std::uint64_t freeBlocks = vfs.f_bfree;
    if (freeBlocks > totalBlocks)
        return 0;
    return (totalBlocks - freeBlocks) * blockSize;
#else
    ULARGE_INTEGER freeAvail{};
    ULARGE_INTEGER total{};
    ULARGE_INTEGER totalFree{};
    const auto wpath = path.wstring();
    if (!::GetDiskFreeSpaceExW(wpath.c_str(), &freeAvail, &total, &totalFree))
        return 0;
    if (totalFree.QuadPart > total.QuadPart)
        return 0;
    return static_cast<std::uint64_t>(total.QuadPart - totalFree.QuadPart);
#endif
}
} // namespace

namespace {
struct MemoryUsageSample {
    double memoryUsageMb{0.0};
    std::map<std::string, std::uint64_t> breakdownBytes;
    std::map<std::string, std::uint64_t> diagnosticCounters;
};

bool envFlagEnabled(const char* name) {
    const char* env = std::getenv(name); // NOLINT(concurrency-mt-unsafe): read-only config snapshot
    if (!env || *env == '\0') {
        return false;
    }
    return yams::config::detail::parseTomlBool(env).value_or(true);
}

bool allocatorBreakdownEnabled() {
#ifdef YAMS_TESTING
    return envFlagEnabled("YAMS_STATUS_ALLOCATOR_BREAKDOWN");
#else
    static const bool enabled = envFlagEnabled("YAMS_STATUS_ALLOCATOR_BREAKDOWN");
    return enabled;
#endif
}

bool mallocStackLoggingEnabled() {
#ifdef YAMS_TESTING
    return envFlagEnabled("MallocStackLogging") || envFlagEnabled("MallocStackLoggingNoCompact");
#else
    static const bool enabled =
        envFlagEnabled("MallocStackLogging") || envFlagEnabled("MallocStackLoggingNoCompact");
    return enabled;
#endif
}

#if defined(__APPLE__)
bool mallocStackLoggingNoCompactEnabled() {
#ifdef YAMS_TESTING
    return envFlagEnabled("MallocStackLoggingNoCompact");
#else
    static const bool enabled = envFlagEnabled("MallocStackLoggingNoCompact");
    return enabled;
#endif
}
#endif

#if defined(__APPLE__)
std::pair<std::uint64_t, std::uint64_t> sampleMallocStackLogFootprint() {
    namespace fs = std::filesystem;
    std::uint64_t bytes = 0;
    std::uint64_t files = 0;
    std::error_code ec;
    const auto pid = static_cast<long long>(::getpid());
    const auto prefix = std::string{"stack-logs."} + std::to_string(pid) + ".";

    fs::path dir{"/private/tmp"};
    if (!fs::exists(dir, ec)) {
        dir = fs::temp_directory_path(ec);
    }
    if (dir.empty() || ec) {
        return {0, 0};
    }

    for (fs::directory_iterator it(dir, fs::directory_options::skip_permission_denied, ec), end;
         !ec && it != end; it.increment(ec)) {
        const auto name = it->path().filename().string();
        if (name.rfind(prefix, 0) != 0) {
            continue;
        }
        ++files;
        if (it->is_regular_file(ec)) {
            bytes += it->file_size(ec);
            if (ec) {
                ec.clear();
            }
        }
    }
    return {bytes, files};
}
#endif

// Read Proportional Set Size (PSS) in kB from smaps_rollup when available (Linux), else 0.
static std::uint64_t readPssKb() {
#if defined(_WIN32)
    // Windows does not expose PSS cheaply; fall back to RSS/working set
    return 0;
#elif defined(__APPLE__)
    return 0;
#else
    std::ifstream in("/proc/self/smaps_rollup");
    if (!in.is_open())
        return 0;
    std::string line;
    while (std::getline(in, line)) {
        if (line.rfind("Pss:", 0) == 0) {
            std::istringstream iss(line);
            std::string label;
            std::uint64_t kb = 0;
            iss >> label >> kb;
            return kb;
        }
    }
    return 0;
#endif
}

// Read Resident Set Size (VmRSS/working set) in kB
static std::uint64_t readRssKb() {
#if defined(_WIN32)
    PROCESS_MEMORY_COUNTERS_EX pmc{};
    if (GetProcessMemoryInfo(GetCurrentProcess(), reinterpret_cast<PROCESS_MEMORY_COUNTERS*>(&pmc),
                             sizeof(pmc))) {
        return static_cast<std::uint64_t>(pmc.WorkingSetSize / 1024ULL);
    }
    return 0;
#elif defined(__APPLE__)
    task_vm_info_data_t info;
    mach_msg_type_number_t count = TASK_VM_INFO_COUNT;
    if (task_info(mach_task_self(), TASK_VM_INFO, (task_info_t)&info, &count) == KERN_SUCCESS) {
        return info.resident_size / 1024;
    }
    return 0;
#else
    std::ifstream status("/proc/self/status");
    if (status.is_open()) {
        std::string line;
        while (std::getline(status, line)) {
            if (line.rfind("VmRSS:", 0) == 0) {
                std::istringstream iss(line);
                std::string label;
                std::uint64_t rss_kb = 0;
                iss >> label >> rss_kb;
                return rss_kb;
            }
        }
    }
    return 0;
#endif
}

// `pss_kb` comes from the rate-limited probe (DaemonMetrics::cachedPssKb); 0 means unknown.
static MemoryUsageSample sampleMemoryUsage(bool includeAllocatorBreakdown, std::uint64_t pss_kb) {
    MemoryUsageSample sample;
    const auto sampleStart = std::chrono::steady_clock::now();

    const std::uint64_t rss_kb = readRssKb();
    if (pss_kb > 0) {
        sample.memoryUsageMb = static_cast<double>(pss_kb) / 1024.0;
        sample.breakdownBytes["pss_bytes"] = pss_kb * 1024ull;
    } else if (rss_kb > 0) {
        sample.memoryUsageMb = static_cast<double>(rss_kb) / 1024.0;
    }
#if !defined(_WIN32) && !defined(__APPLE__)
    // Anonymous vs file-backed split (RssAnon / RssFile+RssShmem, O(1) from /proc/self/status):
    // leaks and allocator retention move anon_bytes; file_bytes is reclaimable mmap/page cache.
    {
        std::ifstream status("/proc/self/status");
        std::string text((std::istreambuf_iterator<char>(status)),
                         std::istreambuf_iterator<char>());
        const auto mem = parseProcStatusMemory(text);
        if (mem.anonBytes > 0) {
            sample.breakdownBytes["anon_bytes"] = mem.anonBytes;
            sample.breakdownBytes["file_bytes"] = mem.fileBytes;
        }
    }
#endif
    if (rss_kb > 0) {
        sample.breakdownBytes["rss_bytes"] = rss_kb * 1024ull;
    }

#if defined(__APPLE__)
    const bool mslEnabled = mallocStackLoggingEnabled();
    const bool mslNoCompact = mallocStackLoggingNoCompactEnabled();
    if (mslEnabled) {
        sample.diagnosticCounters["msl_enabled"] = 1;
    }
    if (mslNoCompact) {
        sample.diagnosticCounters["msl_no_compact_enabled"] = 1;
    }

    task_vm_info_data_t info{};
    mach_msg_type_number_t count = TASK_VM_INFO_COUNT;
    if (task_info(mach_task_self(), TASK_VM_INFO, reinterpret_cast<task_info_t>(&info), &count) ==
        KERN_SUCCESS) {
        if (info.resident_size > 0) {
            sample.breakdownBytes["rss_bytes"] = info.resident_size;
        }
        if (info.resident_size_peak > 0) {
            sample.breakdownBytes["rss_peak_bytes"] = info.resident_size_peak;
        }
        if (info.phys_footprint > 0) {
            sample.breakdownBytes["phys_footprint_bytes"] = info.phys_footprint;
            sample.memoryUsageMb = static_cast<double>(info.phys_footprint) / (1024.0 * 1024.0);
        }
        if (info.internal > 0) {
            sample.breakdownBytes["internal_bytes"] = info.internal;
        }
        if (info.external > 0) {
            sample.breakdownBytes["external_bytes"] = info.external;
        }
        if (info.reusable > 0) {
            sample.breakdownBytes["reusable_bytes"] = info.reusable;
        }
        if (info.compressed > 0) {
            sample.breakdownBytes["compressed_bytes"] = info.compressed;
        }
        if (info.compressed_peak > 0) {
            sample.breakdownBytes["compressed_peak_bytes"] = info.compressed_peak;
        }
    }

    if (includeAllocatorBreakdown) {
        const auto allocatorStart = std::chrono::steady_clock::now();
        malloc_statistics_t mallocStats{};
        if (auto* defaultZone = malloc_default_zone(); defaultZone != nullptr) {
            malloc_zone_statistics(defaultZone, &mallocStats);
            if (mallocStats.size_allocated > 0) {
                sample.breakdownBytes["malloc_allocated_bytes"] = mallocStats.size_allocated;
            }
            if (mallocStats.size_in_use > 0) {
                sample.breakdownBytes["malloc_in_use_bytes"] = mallocStats.size_in_use;
            }
            if (mallocStats.max_size_in_use > 0) {
                sample.breakdownBytes["malloc_peak_in_use_bytes"] = mallocStats.max_size_in_use;
            }
            if (mallocStats.blocks_in_use > 0) {
                sample.breakdownBytes["malloc_blocks_in_use"] = mallocStats.blocks_in_use;
            }
        }
        sample.diagnosticCounters["allocator_sample_us"] =
            static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                                           std::chrono::steady_clock::now() - allocatorStart)
                                           .count());
    }

    if (mslEnabled) {
        const auto mslStart = std::chrono::steady_clock::now();
        const auto [stackLogBytes, stackLogFiles] = sampleMallocStackLogFootprint();
        sample.diagnosticCounters["msl_stack_log_bytes"] = stackLogBytes;
        sample.diagnosticCounters["msl_stack_log_files"] = stackLogFiles;
        sample.diagnosticCounters["msl_stack_log_sample_us"] =
            static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                                           std::chrono::steady_clock::now() - mslStart)
                                           .count());
    }
#endif

    sample.diagnosticCounters["memory_sample_us"] =
        static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                                       std::chrono::steady_clock::now() - sampleStart)
                                       .count());
    return sample;
}

template <typename NumeratorT, typename DenominatorT>
double safeRatio(NumeratorT numerator, DenominatorT denominator) {
    const auto denom = static_cast<double>(denominator);
    if (denom <= 0.0) {
        return 0.0;
    }
    return static_cast<double>(numerator) / denom;
}

// Read CPU usage percent for the current process using platform deltas.
// Percent is relative to total system capacity (all CPUs) and normalized to 0..100.
// A single fully utilized core on a 4-core system will be ~25%.
double readCpuUsagePercent(std::uint64_t& lastProcJiffies, std::uint64_t& lastTotalJiffies) {
#if defined(_WIN32)
    FILETIME idleFT{}, kernelFT{}, userFT{};
    if (!GetSystemTimes(&idleFT, &kernelFT, &userFT)) {
        return 0.0;
    }
    FILETIME createFT{}, exitFT{}, procKernelFT{}, procUserFT{};
    if (!GetProcessTimes(GetCurrentProcess(), &createFT, &exitFT, &procKernelFT, &procUserFT)) {
        return 0.0;
    }
    auto to64 = [](const FILETIME& ft) {
        ULARGE_INTEGER li{};
        li.LowPart = ft.dwLowDateTime;
        li.HighPart = ft.dwHighDateTime;
        return li.QuadPart;
    };

    const std::uint64_t procJiffies = to64(procKernelFT) + to64(procUserFT);
    const std::uint64_t totalJiffies = to64(kernelFT) + to64(userFT);

    if (lastProcJiffies == 0 || lastTotalJiffies == 0 || procJiffies < lastProcJiffies ||
        totalJiffies < lastTotalJiffies) {
        lastProcJiffies = procJiffies;
        lastTotalJiffies = totalJiffies;
        return 0.0;
    }

    const std::uint64_t dProc = procJiffies - lastProcJiffies;
    const std::uint64_t dTotal = totalJiffies - lastTotalJiffies;
    lastProcJiffies = procJiffies;
    lastTotalJiffies = totalJiffies;
    if (dTotal == 0)
        return 0.0;

    double pct = (static_cast<double>(dProc) / static_cast<double>(dTotal)) * 100.0;
    return std::clamp(pct, 0.0, 100.0);
#elif defined(__APPLE__)
    // Process CPU time
    task_thread_times_info_data_t thread_info;
    mach_msg_type_number_t count = TASK_THREAD_TIMES_INFO_COUNT;
    uint64_t procJiffies = 0;
    if (task_info(mach_task_self(), TASK_THREAD_TIMES_INFO, (task_info_t)&thread_info, &count) ==
        KERN_SUCCESS) {
        procJiffies =
            (thread_info.user_time.seconds + thread_info.system_time.seconds) * 100 +
            (thread_info.user_time.microseconds + thread_info.system_time.microseconds) / 10000;
    }

    // Total CPU time
    host_cpu_load_info_data_t cpu_info;
    count = HOST_CPU_LOAD_INFO_COUNT;
    uint64_t totalJiffies = 0;
    if (host_statistics(mach_host_self(), HOST_CPU_LOAD_INFO, (host_info_t)&cpu_info, &count) ==
        KERN_SUCCESS) {
        totalJiffies = cpu_info.cpu_ticks[CPU_STATE_USER] + cpu_info.cpu_ticks[CPU_STATE_SYSTEM] +
                       cpu_info.cpu_ticks[CPU_STATE_NICE] + cpu_info.cpu_ticks[CPU_STATE_IDLE];
    }

    if (lastProcJiffies == 0 || lastTotalJiffies == 0 || procJiffies < lastProcJiffies ||
        totalJiffies < lastTotalJiffies) {
        // Initialize baseline
        lastProcJiffies = procJiffies;
        lastTotalJiffies = totalJiffies;
        return 0.0;
    }

    uint64_t dProc = procJiffies - lastProcJiffies;
    uint64_t dTotal = totalJiffies - lastTotalJiffies;
    lastProcJiffies = procJiffies;
    lastTotalJiffies = totalJiffies;

    if (dTotal == 0) {
        return 0.0;
    }

    double pct = (static_cast<double>(dProc) / static_cast<double>(dTotal)) * 100.0;
    return std::clamp(pct, 0.0, 100.0);
#else
    // Read process jiffies from /proc/self/stat (utime + stime)
    std::ifstream pstat("/proc/self/stat");
    std::uint64_t procJiffies = 0;
    if (pstat.is_open()) {
        std::string content;
        std::getline(pstat, content);
        // stat fields: pid (1) comm (2) state (3) ... utime (14) stime (15)
        // Parse by splitting; comm may contain spaces in parentheses, so find closing ')'
        auto rparen = content.rfind(")");
        std::string tail = (rparen != std::string::npos && rparen + 2 < content.size())
                               ? content.substr(rparen + 2)
                               : content;
        std::istringstream iss(tail);
        // Skip fields 3..13
        for (int i = 0; i < 11; ++i) {
            std::string tmp;
            iss >> tmp;
        }
        std::uint64_t utime = 0, stime = 0;
        iss >> utime >> stime;
        procJiffies = utime + stime;
    }

    // Read total jiffies from /proc/stat aggregate cpu line
    std::ifstream sstat("/proc/stat");
    std::uint64_t totalJiffies = 0;
    if (sstat.is_open()) {
        std::string cpu;
        std::getline(sstat, cpu);
        if (cpu.rfind("cpu ", 0) == 0) {
            std::istringstream iss(cpu.substr(4));
            std::uint64_t user = 0, nice = 0, system = 0, idle = 0, iowait = 0, irq = 0,
                          softirq = 0, steal = 0, guest = 0, guest_nice = 0;
            iss >> user >> nice >> system >> idle >> iowait >> irq >> softirq >> steal >> guest >>
                guest_nice;
            totalJiffies = user + nice + system + idle + iowait + irq + softirq + steal;
        }
    }

    if (lastProcJiffies == 0 || lastTotalJiffies == 0 || procJiffies < lastProcJiffies ||
        totalJiffies < lastTotalJiffies) {
        // Initialize baseline
        lastProcJiffies = procJiffies;
        lastTotalJiffies = totalJiffies;
        return 0.0;
    }
    std::uint64_t dProc = procJiffies - lastProcJiffies;
    std::uint64_t dTotal = totalJiffies - lastTotalJiffies;
    lastProcJiffies = procJiffies;
    lastTotalJiffies = totalJiffies;
    if (dTotal == 0)
        return 0.0;
    double pct = (static_cast<double>(dProc) / static_cast<double>(dTotal)) * 100.0;
    if (pct < 0.0)
        pct = 0.0;
    if (pct > 100.0)
        pct = 100.0; // cap at 100% of total system capacity
    return pct;
#endif
}

std::uint64_t age_ms(std::chrono::steady_clock::time_point now,
                     std::chrono::steady_clock::time_point then) {
    if (then.time_since_epoch().count() == 0) {
        return 0;
    }
    auto age = std::chrono::duration_cast<std::chrono::milliseconds>(now - then).count();
    return age > 0 ? static_cast<std::uint64_t>(age) : 0ULL;
}

} // namespace

std::uint64_t DaemonMetrics::cachedPssKb() const {
    bool idle = false;
    try {
        if (auto snap = TuningSnapshotRegistry::instance().get()) {
            idle = snap->daemonIdle;
        }
    } catch (...) { // NOLINT(bugprone-empty-catch)
    }
    std::lock_guard<std::mutex> lock(pssMutex_);
    return sampleProcessPssKb(pssState_, std::chrono::steady_clock::now(), pssSampleTtl(idle),
                              readPssKb);
}

DaemonMetrics::DaemonMetrics(const DaemonLifecycleFsm* lifecycle, const StateComponent* state,
                             const ServiceManager* services, WorkCoordinator* coordinator,
                             const SocketServer* socketServer)
    : lifecycle_(lifecycle), state_(state), services_(services), socketServer_(socketServer),
      strand_(coordinator->getExecutor()), coordinator_(coordinator) {
    static std::atomic<std::uint64_t> nextInstanceId{1};
    instanceId_ = nextInstanceId.fetch_add(1, std::memory_order_relaxed);
    cacheMs_ = TuneAdvisor::metricsCacheMs();
}

void DaemonMetrics::dispatchOffStrand(std::atomic<bool>& guard, const char* name,
                                      std::function<void()> op) const {
    if (guard.exchange(true, std::memory_order_acq_rel)) {
        return;
    }
    if (!coordinator_) {
        guard.store(false, std::memory_order_release);
        return;
    }
    boost::asio::post(coordinator_->getExecutor(), [&guard, name, op = std::move(op)]() mutable {
        try {
            op();
        } catch (const std::exception& e) {
            spdlog::debug("DaemonMetrics: {} failed: {}", name, e.what());
        } catch (...) {
            spdlog::debug("DaemonMetrics: {} failed (unknown)", name);
        }
        guard.store(false, std::memory_order_release);
    });
}

void DaemonMetrics::dispatchPhysicalWalk() const {
    auto self = shared_from_this();
    dispatchOffStrand(physicalWalkInFlight_, "physical walk", [self = std::move(self)]() {
        const auto walkStart = std::chrono::steady_clock::now();
        std::uint64_t total = 0;
        std::uint64_t casObjectsBytes = 0;
        std::uint64_t refsDbBytes = 0;
        std::uint64_t dbBytes = 0;
        std::uint64_t dbWalBytes = 0;
        std::uint64_t dbShmBytes = 0;
        std::uint64_t vecDbBytes = 0;
        std::uint64_t vecWalBytes = 0;
        std::uint64_t vecIdxBytes = 0;
        std::uint64_t tmpBytes = 0;
        std::uint64_t indexBytes = 0;
        std::error_code ec;
        namespace fs = std::filesystem;
        fs::path root;
        try {
            root =
                self->services_ ? (self->services_->getResolvedDataDir() / "storage") : fs::path{};
        } catch (...) {
            spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
        }
        const auto fingerprint = root.empty() ? 0 : storageTreeFingerprint(root);
        StorageWalkTotals previous;
        {
            std::shared_lock lock(self->cacheMutex_);
            previous = self->lastStorageWalk_;
        }
        const bool reuseWalk = fingerprint != 0 && fingerprint == previous.fingerprint &&
                               walkStart - previous.at < kStorageWalkMaxReuse;
        if (reuseWalk) {
            // No object was added or removed. refs.db changes in place, so re-read only it.
            std::uint64_t refsNow = 0;
#ifdef __unix__
            struct stat st;
            if (::stat((root / "refs.db").c_str(), &st) == 0) {
                refsNow = static_cast<std::uint64_t>(st.st_blocks) * 512ULL;
            }
#else
            refsNow = static_cast<std::uint64_t>(fs::file_size(root / "refs.db", ec));
#endif
            casObjectsBytes = previous.casObjects;
            tmpBytes = previous.tmp;
            refsDbBytes = refsNow;
            total = previous.total - std::min(previous.total, previous.refsDb) + refsNow;
        } else if (!root.empty() && fs::exists(root, ec)) {
            // Native strings (std::wstring on Windows), so the per-file check allocates nothing.
            const fs::path::string_type objectsPrefix = (root / "objects").native();
            const fs::path::string_type tempPrefix = (root / "temp").native();
            for (fs::recursive_directory_iterator
                     it(root, fs::directory_options::skip_permission_denied, ec),
                 end;
                 it != end; it.increment(ec)) {
                if (ec) {
                    ec.clear();
                    continue;
                }
                if (it->is_regular_file(ec)) {
                    std::uint64_t add = 0;
                    try {
#ifdef __unix__
                        struct stat st;
                        if (::stat(it->path().c_str(), &st) == 0 && st.st_blocks > 0) {
                            add = static_cast<std::uint64_t>(st.st_blocks) * 512ULL;
                        } else {
                            add = static_cast<std::uint64_t>(it->file_size(ec));
                        }
#else
                        add = static_cast<std::uint64_t>(it->file_size(ec));
#endif
                    } catch (...) {
                        add = 0;
                    }
                    total += add;
                    const auto& p = it->path();
                    const auto& native = p.native();
                    if (native.starts_with(objectsPrefix)) {
                        casObjectsBytes += add;
                    } else if (p.filename() == "refs.db") {
                        refsDbBytes += add;
                    } else if (native.starts_with(tempPrefix)) {
                        tmpBytes += add;
                    }
                }
            }
        }
        try {
            auto dd = self->services_ ? self->services_->getResolvedDataDir() : fs::path{};
            if (!dd.empty()) {
                auto sizeOf = [&](const fs::path& p) -> std::uint64_t {
                    std::error_code e2;
                    return fs::exists(p, e2) ? static_cast<std::uint64_t>(fs::file_size(p, e2))
                                             : 0ULL;
                };
                dbBytes = sizeOf(dd / "yams.db");
                dbWalBytes = sizeOf(dd / "yams.db-wal");
                dbShmBytes = sizeOf(dd / "yams.db-shm");
                vecDbBytes = sizeOf(dd / "vectors.db");
                vecWalBytes = sizeOf(dd / "vectors.db-wal");
                vecIdxBytes = sizeOf(dd / "vector_index.bin");
                std::uint64_t extIndex = 0;
                std::error_code e3;
                fs::path idxRoot = dd / "search_index";
                if (fs::exists(idxRoot, e3)) {
                    for (fs::recursive_directory_iterator it(idxRoot, e3), end; it != end;
                         it.increment(e3)) {
                        if (e3)
                            break;
                        if (it->is_regular_file(e3))
                            extIndex += static_cast<std::uint64_t>(fs::file_size(it->path(), e3));
                    }
                }
                indexBytes = extIndex;
            }
        } catch (...) {
            spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
        }
        std::uint64_t metaBytes = refsDbBytes + dbBytes + dbWalBytes + dbShmBytes;
        std::uint64_t vecBytes = vecDbBytes + vecIdxBytes;
        std::uint64_t totalComputed =
            casObjectsBytes + metaBytes + indexBytes + vecBytes + tmpBytes;

        const auto walkEnd = std::chrono::steady_clock::now();
        const auto walkDurationMs =
            std::chrono::duration_cast<std::chrono::milliseconds>(walkEnd - walkStart).count();

        std::unique_lock lock(self->cacheMutex_);
        if (!reuseWalk) {
            self->lastStorageWalk_ = {.fingerprint = fingerprint,
                                      .at = walkStart,
                                      .total = total,
                                      .casObjects = casObjectsBytes,
                                      .refsDb = refsDbBytes,
                                      .tmp = tmpBytes};
        }
        self->lastPhysicalBytes_ = (totalComputed > 0) ? totalComputed : total;
        self->lastPhysicalAt_ = walkEnd;
        self->lastWalkDurationMs_ =
            static_cast<std::uint64_t>(std::max<std::int64_t>(0, walkDurationMs));
        self->cached_.casPhysicalBytes = casObjectsBytes;
        self->cached_.metadataPhysicalBytes = metaBytes;
        self->cached_.indexPhysicalBytes = indexBytes;
        self->cached_.vectorPhysicalBytes = vecBytes;
        self->cached_.logsTmpPhysicalBytes = tmpBytes;
        self->cached_.physicalTotalBytes = (totalComputed > 0) ? totalComputed : total;
        self->cachedMetadataWalBytes_ = dbWalBytes;
        self->cachedVectorWalBytes_ = vecWalBytes;
        self->hasWalSizeCache_ = true;
    });
}

void DaemonMetrics::dispatchStoreStatsRefresh() const {
    if (!services_) {
        return;
    }
    auto self = shared_from_this();
    dispatchOffStrand(
        storeStatsCollectInFlight_, "store stats refresh", [self = std::move(self)]() {
            auto cs = self->services_->getContentStore();
            if (!cs)
                return;
            auto ss = cs->getStats();
            CachedStoreStats cached;
            cached.totalObjects = ss.totalObjects;
            cached.totalBytes = ss.totalBytes;
            cached.totalUncompressedBytes = ss.totalUncompressedBytes;
            cached.deduplicatedBytes = ss.deduplicatedBytes;
            cached.uniqueBlocks = ss.uniqueBlocks;
            cached.compressionSaved = ss.compressionSaved();
            cached.dedupRatio = ss.dedupRatio();
            cached.populated = true;
            self->cachedDedupSavedBytes_.store(cached.deduplicatedBytes, std::memory_order_relaxed);
            self->cachedStoreStatsPopulated_.store(true, std::memory_order_release);
            std::unique_lock lock(self->cacheMutex_);
            self->cachedStoreStats_ = cached;
            self->lastStoreStatsAt_ = std::chrono::steady_clock::now();
        });
}

void DaemonMetrics::dispatchDetailedCollect() const {
    auto self = shared_from_this();
    dispatchOffStrand(detailedCollectInFlight_, "detailed collect", [self = std::move(self)]() {
        auto detailedSnapshot = std::make_shared<MetricsSnapshot>(self->collectSnapshot(true));
        const auto publishedAt = std::chrono::steady_clock::now();
        auto bundle = std::make_shared<CachedSnapshotState>();
        {
            std::unique_lock lock(self->cacheMutex_);
            self->cachedDetailedSnapshot_ = detailedSnapshot;
            self->lastDetailedUpdate_ = publishedAt;
            bundle->fast = self->cachedSnapshot_;
            bundle->detailed = self->cachedDetailedSnapshot_;
            bundle->fastAt = self->lastUpdate_;
            bundle->detailedAt = self->lastDetailedUpdate_;
        }
        bundle->generation = self->bundleGeneration_.fetch_add(1, std::memory_order_acq_rel) + 1;
        self->publishedBundle_.store(std::move(bundle));
    });
}

void DaemonMetrics::setSocketServer(const SocketServer* socketServer) {
    {
        std::unique_lock lock(cacheMutex_);
        socketServer_ = socketServer;

        // Invalidate snapshot cache so newly-attached SocketServer details (e.g. proxy socket path)
        // become visible immediately to status callers.
        cachedSnapshot_.reset();
        cachedDetailedSnapshot_.reset();
        lastUpdate_ = {};
        lastDetailedUpdate_ = {};
    }
    bundleGeneration_.fetch_add(1, std::memory_order_acq_rel);
    publishedBundle_.store(nullptr);
}

// A failed shutdown must not return while coroutines still use this object;
// std::terminate is the safe outcome.
// NOLINTNEXTLINE(bugprone-exception-escape)
DaemonMetrics::~DaemonMetrics() {
    stopPolling();
}

void DaemonMetrics::startPolling() {
    if (pollingActive_.exchange(true)) {
        return; // Already running
    }
    // Mark as not stopped before spawning the coroutine
    polling_->completion.markStarted();
    coordinator_->spawnDetached(strand_, pollingLoop());
}

namespace {
// How long stopPolling() waits for the loop to publish its exit. The loop completes within one
// iteration while its io_context runs; it never completes when the WorkCoordinator stopped first
// (the frame is abandoned at its co_await until the io_context is destroyed).
constexpr auto kPollingStopBudget = std::chrono::milliseconds(2000);
// A crash loses at most this much of the lifetime totals.
constexpr auto kLifetimeSaveInterval = std::chrono::seconds(60);
} // namespace

void DaemonMetrics::stopPolling() {
    const bool shouldStopPolling = !polling_->completion.isStopped();

    if (shouldStopPolling) {
        // Signal the polling loop to stop
        pollingActive_.store(false, std::memory_order_release);

        // Cancel the timer via the strand to wake up the coroutine. This must be done on the
        // strand to avoid racing with async_wait. The handler holds the lifecycle state, not
        // `this`: it may run (or be destroyed unrun) after this object is gone.
        boost::asio::post(strand_, [lifecycle = polling_]() {
            if (auto* timer = lifecycle->timer.load(std::memory_order_acquire)) {
                timer->cancel();
            }
        });

        if (!polling_->completion.waitFor(kPollingStopBudget)) {
            spdlog::warn("DaemonMetrics: polling loop did not complete within {}ms; its "
                         "WorkCoordinator has most likely stopped and the frame is abandoned "
                         "until the io_context is destroyed",
                         kPollingStopBudget.count());
        }
    }

    // getSnapshot()/refresh() may dispatch off-strand collectors even when the
    // polling loop was never started.  Always wait for those collectors before
    // allowing the metrics object to be destroyed; their lambdas update this
    // object's caches and guard atomics.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(2000);
    while (std::chrono::steady_clock::now() < deadline) {
        const bool anyInFlight = physicalWalkInFlight_.load(std::memory_order_acquire) ||
                                 detailedCollectInFlight_.load(std::memory_order_acquire) ||
                                 storeStatsCollectInFlight_.load(std::memory_order_acquire) ||
                                 lifetimeIoInFlight_.load(std::memory_order_acquire);
        if (!anyInFlight)
            break;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
}

LifetimeCounters::LifetimeReadout
DaemonMetrics::readCumulativeCounts(std::uint64_t& outSeq,
                                    std::optional<std::uint64_t> preloadedSearchQueries,
                                    bool hasPreloadedSearch) const {
    LifetimeTotals currents{};
    std::uint8_t mask = 0;
    auto setVal = [&](LifetimeCounter counter, std::uint64_t val) noexcept {
        const auto idx = static_cast<std::size_t>(counter);
        currents[idx] = val;
        mask |= static_cast<std::uint8_t>(1U << idx);
    };
    if (state_) {
        const auto& stats = state_->stats;
        setVal(LifetimeCounter::Requests, stats.requestsProcessed.load(std::memory_order_relaxed));
        setVal(LifetimeCounter::RepairBatches,
               stats.repairBatchesAttempted.load(std::memory_order_relaxed));
        setVal(LifetimeCounter::RepairEmbeddings,
               stats.repairEmbeddingsGenerated.load(std::memory_order_relaxed));
    }
    if (services_) {
        // Without an engine the count reads zero, which observe() would take as a restart.
        if (hasPreloadedSearch) {
            if (preloadedSearchQueries.has_value()) {
                setVal(LifetimeCounter::Searches, *preloadedSearchQueries);
            }
        } else if (auto engine = services_->getSearchEngineSnapshot()) {
            setVal(LifetimeCounter::Searches,
                   engine->getStatistics().totalQueries.load(std::memory_order_relaxed));
        }
        if (auto queue = services_->getPostIngestQueue()) {
            setVal(LifetimeCounter::PostIngestProcessed, queue->processed());
            setVal(LifetimeCounter::PostIngestFailed, queue->failed());
        }
    }
    if (cachedStoreStatsPopulated_.load(std::memory_order_acquire)) {
        setVal(LifetimeCounter::DedupSavedBytes,
               cachedDedupSavedBytes_.load(std::memory_order_relaxed));
    }

    // Lock-free seqlock fast path: when none of the observed raw counters moved since the last
    // observation, serve the published monotonic totals without acquiring any mutex.
    const auto seq1 = lifetimeSeq_.load(std::memory_order_acquire);
    if ((seq1 & 1ULL) == 0 && seq1 != 0 && lastRawMask_.load(std::memory_order_relaxed) == mask) {
        bool unchanged = true;
        for (std::size_t i = 0; i < kLifetimeCounterCount; ++i) {
            if (lastRawObserved_[i].load(std::memory_order_relaxed) != currents[i]) {
                unchanged = false;
                break;
            }
        }
        if (unchanged) {
            LifetimeCounters::LifetimeReadout fastOut{};
            for (std::size_t i = 0; i < kLifetimeCounterCount; ++i) {
                fastOut.sinceStart[i] = cachedSinceStart_[i].load(std::memory_order_relaxed);
                fastOut.totals[i] = cachedTotals_[i].load(std::memory_order_relaxed);
            }
            fastOut.isOpen = cachedLifetimeOpen_.load(std::memory_order_relaxed);
            std::atomic_thread_fence(std::memory_order_acquire);
            if (lifetimeSeq_.load(std::memory_order_relaxed) == seq1) {
                outSeq = seq1;
                return fastOut;
            }
        }
    }

    // Slow path: at least one raw counter moved (or first observation / open() invalidated cache).
    std::lock_guard observeLock(lifetimeObserveMutex_);
    const auto readout = lifetime_.observeBatch(currents, mask);
    const auto prevSeq = lifetimeSeq_.load(std::memory_order_relaxed);
    lifetimeSeq_.store(prevSeq + 1, std::memory_order_relaxed);
    std::atomic_thread_fence(std::memory_order_release);
    for (std::size_t i = 0; i < kLifetimeCounterCount; ++i) {
        lastRawObserved_[i].store(currents[i], std::memory_order_relaxed);
        cachedSinceStart_[i].store(readout.sinceStart[i], std::memory_order_relaxed);
        cachedTotals_[i].store(readout.totals[i], std::memory_order_relaxed);
    }
    lastRawMask_.store(mask, std::memory_order_relaxed);
    cachedLifetimeOpen_.store(readout.isOpen, std::memory_order_relaxed);
    const auto newSeq = prevSeq + 2;
    lifetimeSeq_.store(newSeq, std::memory_order_release);
    outSeq = newSeq;
    return readout;
}

void DaemonMetrics::observeLifetimeCounters() const {
    std::uint64_t seq = 0;
    (void)readCumulativeCounts(seq);
}

void DaemonMetrics::populateCumulativeCounts(MetricsSnapshot& out) const {
    std::uint64_t seq = 0;
    const auto readout = readCumulativeCounts(seq);
    // Cached snapshots can be tens of seconds old, and the search count restarts with the
    // engine. Take the counts since start from the same place as the totals.
    const auto of = [&readout](LifetimeCounter counter) {
        return readout.sinceStart[static_cast<std::size_t>(counter)];
    };
    out.requestsProcessed = of(LifetimeCounter::Requests);
    out.searchExecuted = of(LifetimeCounter::Searches);
    out.postIngestProcessed = of(LifetimeCounter::PostIngestProcessed);
    out.postIngestFailed = of(LifetimeCounter::PostIngestFailed);
    out.repairBatchesAttempted = of(LifetimeCounter::RepairBatches);
    out.repairEmbeddingsGenerated = of(LifetimeCounter::RepairEmbeddings);
    out.casDedupSavedBytes = of(LifetimeCounter::DedupSavedBytes);
    if (readout.isOpen) {
        out.lifetimeTotals = readout.totals;
    }
}

void DaemonMetrics::openOrSaveLifetimeCounters() {
    if (!lifetime_.isOpen()) {
        const auto dataDir = services_ ? services_->getResolvedDataDir() : std::filesystem::path{};
        if (dataDir.empty()) {
            return;
        }
        if (auto opened = lifetime_.open(dataDir / "lifetime_counters.json"); !opened) {
            spdlog::warn("DaemonMetrics: {}", opened.error().message);
            return;
        }
        // Monotonically advance lifetimeSeq_ (never reset to 0, preventing ABA collisions with
        // concurrent readers and DecoratedSlot) and install an impossible 7-bit mask so the next
        // readCumulativeCounts() refreshes the cache with the newly loaded totals.
        std::lock_guard observeLock(lifetimeObserveMutex_);
        const auto prevSeq = lifetimeSeq_.load(std::memory_order_relaxed);
        lifetimeSeq_.store(prevSeq + 1, std::memory_order_relaxed);
        std::atomic_thread_fence(std::memory_order_release);
        lastRawMask_.store(0xFFu, std::memory_order_relaxed);
        cachedLifetimeOpen_.store(true, std::memory_order_relaxed);
        lifetimeSeq_.store(prevSeq + 2, std::memory_order_release);
    }
    if (auto saved = lifetime_.save(); !saved) {
        spdlog::warn("DaemonMetrics: {}", saved.error().message);
    }
}

void DaemonMetrics::dispatchLifetimeIo(std::chrono::steady_clock::time_point now) {
    if (lastLifetimeIoAt_.time_since_epoch().count() != 0 &&
        now - lastLifetimeIoAt_ < kLifetimeSaveInterval) {
        return;
    }
    if (!services_ || services_->getResolvedDataDir().empty()) {
        return; // polling starts before the data directory is known; look again next time
    }
    lastLifetimeIoAt_ = now;
    dispatchOffStrand(lifetimeIoInFlight_, "lifetime counters",
                      [self = shared_from_this()]() { self->openOrSaveLifetimeCounters(); });
}

void DaemonMetrics::saveLifetimeCounters() {
    try {
        if (auto store = services_ ? services_->getContentStore() : nullptr) {
            const auto deduplicated = store->getStats().deduplicatedBytes;
            cachedDedupSavedBytes_.store(deduplicated, std::memory_order_relaxed);
            cachedStoreStatsPopulated_.store(true, std::memory_order_release);
            std::unique_lock lock(cacheMutex_);
            cachedStoreStats_.deduplicatedBytes = deduplicated;
            cachedStoreStats_.populated = true;
        }
        observeLifetimeCounters();
        openOrSaveLifetimeCounters();
    } catch (const std::exception& e) {
        spdlog::warn("DaemonMetrics: lifetime counters not saved: {}", e.what());
    }
}

boost::asio::awaitable<void> DaemonMetrics::pollingLoop() {
    boost::asio::steady_timer timer(co_await boost::asio::this_coro::executor);
    // Publish the timer for cancellation and the exit for stopPolling() through the shared
    // lifecycle state. The guard runs on every exit: normal, exception, or frame destruction
    // after the io_context stopped with the loop suspended (then possibly after ~DaemonMetrics,
    // which is why it holds the state and not `this`).
    const auto lifecycle = polling_;
    lifecycle->timer.store(&timer, std::memory_order_release);
    struct PollingExitGuard {
        std::shared_ptr<PollingLifecycle> lifecycle;
        ~PollingExitGuard() {
            lifecycle->timer.store(nullptr, std::memory_order_release);
            lifecycle->completion.complete();
        }
    } exitGuard{lifecycle};
    spdlog::info("DaemonMetrics: polling loop started (interval={}ms)", cacheMs_);

    while (pollingActive_.load(std::memory_order_relaxed)) {
        try {
            // Poll CPU and memory here, and cache the results.
            {
                double cpu = readCpuUsagePercent(lastProcJiffies_, lastTotalJiffies_);
                const bool includeAllocatorBreakdown =
                    allocatorBreakdownEnabled() || mallocStackLoggingEnabled();
                auto memSample = sampleMemoryUsage(includeAllocatorBreakdown, cachedPssKb());

                std::unique_lock lock(cacheMutex_);
                cached_.cpuUsagePercent = cpu;
                cached_.memoryUsageMb = memSample.memoryUsageMb;
                cached_.memoryBreakdownBytes = std::move(memSample.breakdownBytes);
                cached_.diagnosticCounters = std::move(memSample.diagnosticCounters);
            }

            // Update expensive DB counts in background (separate from snapshot cache)
            auto now = std::chrono::steady_clock::now();
            bool updateCounts = false;
            {
                std::shared_lock lk(cacheMutex_);
                if (lastDocCountsAt_.time_since_epoch().count() == 0) {
                    updateCounts = true; // First time
                } else {
                    auto age = std::chrono::duration_cast<std::chrono::milliseconds>(
                                   now - lastDocCountsAt_)
                                   .count();
                    updateCounts = (age < 0) || (static_cast<uint32_t>(age) >= docCountsTtlMs_);
                }
            }

            // Read from component-owned atomic counters on every poll (no DB queries!)
            try {
                auto mr = services_ ? services_->getMetadataRepo() : nullptr;
                auto vdb = services_ ? services_->getVectorDatabase() : nullptr;

                uint64_t total = 0, indexed = 0, extracted = 0, embedded = 0, vectorRows = 0;
                if (mr) {
                    total = mr->getCachedDocumentCount();
                    indexed = mr->getCachedIndexedCount();
                    extracted = mr->getCachedExtractedCount();
                    embedded = mr->getCachedEmbeddedCount();
                }

                if (vdb && vdb->isInitialized()) {
                    vectorRows = vdb->getVectorCount(); // Returns cached count (no DB query)
                }

                std::unique_lock lock(cacheMutex_);
                cachedDocumentsTotal_ = total;
                cachedDocumentsIndexed_ = indexed;
                cachedDocumentsExtracted_ = extracted;
                cachedDocumentsEmbedded_ = embedded;
                cachedVectorRows_ = vectorRows;
            } catch (const std::exception& e) {
                spdlog::debug("DaemonMetrics: failed to update document counts: {}", e.what());
            } catch (...) {
                spdlog::debug("DaemonMetrics: failed to update document counts (unknown)");
            }

            if (updateCounts) {
                std::uint64_t vecDbSize = 0;
                bool sampledVecDbSize = false;
                if (services_) {
                    auto dd = services_->getResolvedDataDir();
                    if (!dd.empty()) {
                        std::error_code ec;
                        const auto sz = std::filesystem::file_size(dd / "vectors.db", ec);
                        vecDbSize = ec ? 0 : static_cast<std::uint64_t>(sz);
                        sampledVecDbSize = true;
                    }
                }
                {
                    std::unique_lock lock(cacheMutex_);
                    lastDocCountsAt_ = now;
                    if (sampledVecDbSize) {
                        cachedVectorDbSizeBytes_ = vecDbSize;
                        hasVectorDbSizeCache_ = true;
                    }
                }
                // Check if search engine needs re-tuning based on corpus growth
                // Delegate to SearchComponent which handles rate limiting and atomic guards
                try {
                    if (services_) {
                        if (auto* searchComp = services_->getSearchComponent()) {
                            searchComp->checkAndTriggerRebuildIfNeeded();
                        }
                    }
                } catch (...) {
                    spdlog::debug(
                        "[DaemonMetrics] best-effort metric probe failed with unknown exception");
                }
            }

            // Update physical filesystem stats in background (adaptive TTL).
            // The TTL scales with the previous walk's duration so a slow walk
            // on a large/external mount does not re-fire before it finishes.
            bool updatePhysical = false;
            {
                std::shared_lock lk(cacheMutex_);
                if (lastPhysicalAt_.time_since_epoch().count() == 0) {
                    updatePhysical = true;
                } else {
                    const auto age =
                        std::chrono::duration_cast<std::chrono::milliseconds>(now - lastPhysicalAt_)
                            .count();
                    const auto ttlMs = computePhysicalWalkTtl(lastWalkDurationMs_);
                    updatePhysical = (age < 0) || (static_cast<std::uint64_t>(age) >= ttlMs);
                }
            }

            if (updatePhysical) {
                // Disk walk can iterate millions of CAS objects on large corpora.
                // Run it off the polling strand so it cannot starve snapshot
                // publishes — the polling loop continues immediately regardless
                // of how long the walk takes. dispatchPhysicalWalk is a no-op if
                // a previous walk is still running.
                dispatchPhysicalWalk();
            }

            // Refresh cached snapshots in background so request-time status calls can return
            // immediately without synchronous recompute. collectSnapshot(false) is fast
            // (atomics + lifecycle snapshot + topology telemetry).
            auto fastSnapshot = std::make_shared<MetricsSnapshot>(collectSnapshot(false));
            const auto publishedAt = std::chrono::steady_clock::now();
            bool refreshDetailed =
                detailedRefreshQueued_.exchange(false, std::memory_order_acq_rel);
            {
                std::shared_lock lock(cacheMutex_);
                if (!cachedDetailedSnapshot_ ||
                    lastDetailedUpdate_.time_since_epoch().count() == 0) {
                    refreshDetailed = true;
                } else if (!refreshDetailed) {
                    refreshDetailed = age_ms(publishedAt, lastDetailedUpdate_) >=
                                      static_cast<std::uint64_t>(tunerStateTtlMs_);
                }
            }
            {
                std::unique_lock lock(cacheMutex_);
                cachedSnapshot_ = fastSnapshot;
                lastUpdate_ = publishedAt;
            }
            refreshQueued_.store(false, std::memory_order_release);
            dispatchLifetimeIo(publishedAt);
            // collectSnapshot(true) runs enrichDetailedSnapshot which hits SQLite
            // (corpus stats) and SearchEngineManager; can take tens of seconds on
            // big corpora. Run it off the strand so fast snapshot publishes are
            // not starved. dispatchDetailedCollect coalesces concurrent requests.
            if (refreshDetailed) {
                dispatchDetailedCollect();
            }
        } catch (const std::exception& e) {
            spdlog::warn("DaemonMetrics: polling iteration failed: {}", e.what());
        } catch (...) {
            spdlog::warn("DaemonMetrics: polling iteration failed (unknown exception)");
        }

        pollingIterations_.fetch_add(1, std::memory_order_acq_rel);

        // Sleep until the next poll. While the daemon is idle this follows the tuning idle
        // tick instead of cacheMs_ (250 ms by default, i.e. 4 wakeups/s on an idle daemon);
        // a status request whose cache is stale cancels the timer to refresh at once.
        timer.expires_after(nextPollDelay());
        auto [ec] = co_await timer.async_wait(boost::asio::as_tuple(boost::asio::use_awaitable));
        // Timer cancel is used for two purposes:
        //   1. stopPolling() — sets pollingActive_=false first, then cancels.
        //   2. scheduleBackgroundRefresh() — cancels the timer to wake the loop
        //      early for an on-demand refresh. pollingActive_ stays true.
        // Only exit on (1). Previously this branch exited on any cancel, so the
        // first refresh() killed the polling loop and status went permanently stale.
        if (ec == boost::asio::error::operation_aborted &&
            !pollingActive_.load(std::memory_order_acquire)) {
            break;
        }
    }
    // exitGuard clears the timer pointer and completes the lifecycle on return.
    spdlog::info("DaemonMetrics: polling loop stopped");
}

std::chrono::milliseconds DaemonMetrics::nextPollDelay() const {
    const auto base = std::chrono::milliseconds(std::max<uint32_t>(cacheMs_, 1));
    if (refreshQueued_.load(std::memory_order_acquire) ||
        detailedRefreshQueued_.load(std::memory_order_acquire)) {
        return base; // a client is waiting on this refresh
    }
    auto snap = TuningSnapshotRegistry::instance().get();
    if (!snap || !snap->daemonIdle) {
        return base;
    }
    return std::max(base, std::chrono::milliseconds(TuneAdvisor::idleTickMs()));
}

void DaemonMetrics::refresh() {
    scheduleBackgroundRefresh(false);
}

std::shared_ptr<const MetricsSnapshot> DaemonMetrics::getSnapshot(bool detailed) const {
    return buildDecoratedSnapshot(detailed);
}

std::shared_ptr<const DaemonMetrics::CachedSnapshotState>
DaemonMetrics::loadPublishedBundle() const {
    const auto gen = bundleGeneration_.load(std::memory_order_acquire);
    struct TlsBundlePin {
        std::uint64_t instanceId{0};
        std::uint64_t generation{0};
        std::shared_ptr<const CachedSnapshotState> bundle;
    };
    thread_local TlsBundlePin pin{};
    if (pin.instanceId == instanceId_ && pin.generation == gen && pin.bundle) {
        return pin.bundle;
    }
    auto loaded = publishedBundle_.load();
    pin.instanceId = instanceId_;
    pin.generation = loaded ? loaded->generation : gen;
    pin.bundle = loaded;
    return loaded;
}

DaemonMetrics::CachedSnapshotState DaemonMetrics::loadCachedSnapshotState() const {
    if (auto bundle = loadPublishedBundle()) {
        return *bundle;
    }
    return {};
}

DaemonMetrics::SnapshotFreshness
DaemonMetrics::evaluateSnapshotFreshness(const CachedSnapshotState& state,
                                         std::chrono::steady_clock::time_point now) const {
    SnapshotFreshness freshness;
    freshness.snapshotAgeMs = age_ms(now, state.fastAt);
    freshness.snapshotStale =
        state.fastAt.time_since_epoch().count() == 0 ||
        (cacheMs_ > 0 && freshness.snapshotAgeMs >= static_cast<std::uint64_t>(cacheMs_));

    freshness.detailAvailable = (state.detailed != nullptr);
    freshness.detailAgeMs = freshness.detailAvailable ? age_ms(now, state.detailedAt) : 0ULL;
    const auto freshnessBudgetMs = static_cast<std::uint64_t>(std::max<uint32_t>(cacheMs_, 1));
    freshness.detailStale = !freshness.detailAvailable ||
                            state.detailedAt.time_since_epoch().count() == 0 ||
                            (freshness.detailAgeMs >= freshnessBudgetMs);
    return freshness;
}

void DaemonMetrics::applySnapshotFreshness(MetricsSnapshot& snapshot,
                                           const SnapshotFreshness& freshness) const {
    snapshot.statusSnapshotAgeMs = freshness.snapshotAgeMs;
    snapshot.statusSnapshotStale = freshness.snapshotStale;
    snapshot.statusDetailAvailable = freshness.detailAvailable;
    snapshot.statusDetailAgeMs = freshness.detailAgeMs;
    snapshot.statusDetailStale = freshness.detailStale;
}

void DaemonMetrics::publishSnapshotPair(const std::shared_ptr<MetricsSnapshot>& fastSnapshot,
                                        const std::shared_ptr<MetricsSnapshot>& detailedSnapshot,
                                        std::chrono::steady_clock::time_point publishedAt) const {
    auto bundle = std::make_shared<CachedSnapshotState>();
    {
        std::unique_lock lock(cacheMutex_);
        cachedSnapshot_ = fastSnapshot;
        lastUpdate_ = publishedAt;
        if (detailedSnapshot) {
            cachedDetailedSnapshot_ = detailedSnapshot;
            lastDetailedUpdate_ = publishedAt;
        }
        bundle->fast = cachedSnapshot_;
        bundle->detailed = cachedDetailedSnapshot_;
        bundle->fastAt = lastUpdate_;
        bundle->detailedAt = lastDetailedUpdate_;
    }
    bundle->generation = bundleGeneration_.fetch_add(1, std::memory_order_acq_rel) + 1;
    publishedBundle_.store(std::move(bundle));
}

std::shared_ptr<const MetricsSnapshot>
DaemonMetrics::collectAndPublishSnapshot(bool detailed) const {
    auto publishedAt = std::chrono::steady_clock::now();
    auto fastSnapshot = std::make_shared<MetricsSnapshot>(collectSnapshot(false));
    std::shared_ptr<MetricsSnapshot> detailedSnapshot;
    if (detailed) {
        detailedSnapshot = std::make_shared<MetricsSnapshot>(collectSnapshot(true));
    }

    publishSnapshotPair(fastSnapshot, detailedSnapshot, publishedAt);

    MetricsSnapshot out = detailed ? *detailedSnapshot : *fastSnapshot;
    SnapshotFreshness freshness;
    freshness.snapshotAgeMs = 0;
    freshness.snapshotStale = false;
    freshness.detailAgeMs = 0;
    freshness.detailStale = !detailed;
    freshness.detailAvailable = detailed;
    applySnapshotFreshness(out, freshness);
    return std::make_shared<const MetricsSnapshot>(std::move(out));
}

MetricsSnapshot DaemonMetrics::buildMinimalSnapshot() const {
    MetricsSnapshot out;
    out.version = YAMS_VERSION_STRING;
    try {
        auto now = std::chrono::steady_clock::now();
        auto uptime = now - state_->stats.startTime;
        out.uptimeSeconds = static_cast<std::size_t>(
            std::chrono::duration_cast<std::chrono::seconds>(uptime).count());
        out.requestsProcessed = state_->stats.requestsProcessed.load();
        out.activeConnections = state_->stats.activeConnections.load();
        out.maxConnections = state_->stats.maxConnections.load();
        out.connectionSlotsFree = state_->stats.connectionSlotsFree.load();
        // Snapshot SocketServer-derived metrics under the same lock used by setSocketServer() so
        // stop/reset cannot race with these raw-pointer reads.
        {
            std::shared_lock lock(cacheMutex_);
            out.oldestConnectionAge =
                socketServer_ ? socketServer_->oldestConnectionAgeSeconds() : 0;
            if (socketServer_) {
                out.proxyActiveConnections = socketServer_->proxyActiveConnections();
                out.proxySocketPath = socketServer_->proxySocketPath().string();
            }
        }
        out.forcedCloseCount = state_->stats.forcedCloseCount.load();
        out.ipcTasksPending = state_->stats.ipcTasksPending.load();
        out.ipcTasksActive = state_->stats.ipcTasksActive.load();
        out.repairRunning = state_->stats.repairRunning.load(std::memory_order_relaxed);
        out.repairInProgress = state_->stats.repairInProgress.load(std::memory_order_relaxed);
        out.repairQueueDepth = state_->stats.repairQueueDepth.load(std::memory_order_relaxed);
        out.repairBatchesAttempted =
            state_->stats.repairBatchesAttempted.load(std::memory_order_relaxed);
        out.repairEmbeddingsGenerated =
            state_->stats.repairEmbeddingsGenerated.load(std::memory_order_relaxed);
        out.repairEmbeddingsSkipped =
            state_->stats.repairEmbeddingsSkipped.load(std::memory_order_relaxed);
        out.repairFailedOperations =
            state_->stats.repairFailedOperations.load(std::memory_order_relaxed);
        out.repairIdleTicks = state_->stats.repairIdleTicks.load(std::memory_order_relaxed);
        out.repairBusyTicks = state_->stats.repairBusyTicks.load(std::memory_order_relaxed);
        out.repairTotalBacklog = state_->stats.repairTotalBacklog.load(std::memory_order_relaxed);
        out.repairProcessed = state_->stats.repairProcessed.load(std::memory_order_relaxed);
        out.repairPathTreeRepaired =
            state_->stats.repairPathTreeRepaired.load(std::memory_order_relaxed);
        out.repairCurrentOperationCode =
            state_->stats.repairCurrentOperationCode.load(std::memory_order_relaxed);
        const auto repairStartedMs =
            state_->stats.repairCurrentOperationStartedMs.load(std::memory_order_relaxed);
        if (out.repairCurrentOperationCode > 0 && repairStartedMs > 0) {
            const auto nowMs =
                static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                               std::chrono::steady_clock::now().time_since_epoch())
                                               .count());
            out.repairCurrentOperationElapsedMs =
                nowMs > repairStartedMs ? nowMs - repairStartedMs : 0;
        }
        if (services_) {
            try {
                out.workerActive = services_->getWorkerActive();
                out.workerQueued = services_->getWorkerQueueDepth();
            } catch (...) {
                spdlog::debug(
                    "[DaemonMetrics] best-effort metric probe failed with unknown exception");
            }
            try {
                if (auto pq = services_->getPostIngestQueue()) {
                    out.postIngestQueued = pq->size();
                    out.postIngestInflight = pq->totalInFlight();
                    out.postIngestCapacity = pq->capacity();
                    const std::size_t rpcCap =
                        static_cast<std::size_t>(TuneAdvisor::postIngestRpcQueueMax());
                    out.postIngestRpcCapacity = rpcCap;
                    if (rpcCap > 0) {
                        auto rpcCh =
                            InternalEventBus::instance()
                                .get_channel<InternalEventBus::PostIngestTask>("post_ingest_rpc");
                        if (rpcCh) {
                            out.postIngestRpcQueued = rpcCh->size_approx();
                        }
                    }
                }
            } catch (...) {
                spdlog::debug(
                    "[DaemonMetrics] best-effort metric probe failed with unknown exception");
            }
            try {
                auto searchLoad = services_->getSearchLoadMetrics();
                out.searchActive = searchLoad.active;
                out.searchQueued = searchLoad.queued;
                out.searchExecuted = searchLoad.executed;
            } catch (...) {
                spdlog::debug(
                    "[DaemonMetrics] best-effort metric probe failed with unknown exception");
            }
            auto topology = services_->getTopologyTelemetrySnapshot();
            out.topologyRebuildRunning = topology.rebuildRunning;
            out.topologyArtifactsFresh = topology.artifactsFresh;
            out.topologyLastRunSucceeded = topology.lastRunSucceeded;
            out.topologyLastRunSkipped = topology.lastRunSkipped;
            out.topologyLastRunFullRebuild = topology.lastRunFullRebuild;
            out.topologyLastRunStored = topology.lastRunStored;
            out.topologyDirtyDocuments = topology.dirtyDocumentCount;
            out.topologyLastSuccessAgeMs = topology.lastSuccessAgeMs;
            out.topologyRebuildLagMs = topology.rebuildLagMs;
            out.topologyRebuildRunningAgeMs = topology.rebuildRunningAgeMs;
            out.topologyLastDurationMs = topology.lastDurationMs;
            out.topologyRebuildsTotal = topology.rebuildsTotal;
            out.topologyRebuildFailuresTotal = topology.rebuildFailuresTotal;
            out.topologyLastDocumentsRequested = topology.lastDocumentsRequested;
            out.topologyLastDocumentsProcessed = topology.lastDocumentsProcessed;
            out.topologyLastDocumentsMissingEmbeddings = topology.lastDocumentsMissingEmbeddings;
            out.topologyLastDocumentsMissingGraphNodes = topology.lastDocumentsMissingGraphNodes;
            out.topologyLastClustersBuilt = topology.lastClustersBuilt;
            out.topologyLastMembershipsBuilt = topology.lastMembershipsBuilt;
            out.topologyLastDirtySeedCount = topology.lastDirtySeedCount;
            out.topologyLastDirtyRegionDocs = topology.lastDirtyRegionDocs;
            out.topologyLastCoalescedDirtySets = topology.lastCoalescedDirtySets;
            out.topologyLastFallbackFullRebuilds = topology.lastFallbackFullRebuilds;
            out.topologyLastReason = topology.lastReason;
            out.topologyLastSnapshotId = topology.lastSnapshotId;
            out.topologyLastAlgorithm = topology.lastAlgorithm;
        }
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }
    return out;
}

DaemonMetrics::LiveCounterOverlay
DaemonMetrics::collectLiveOverlay(const MetricsSnapshot& base) const {
    LiveCounterOverlay live;
    if (!services_) {
        return live;
    }
    live.populated = true;
    live.documentsTotal = base.documentsTotal;
    live.documentsIndexed = base.documentsIndexed;
    live.documentsContentExtracted = base.documentsContentExtracted;
    live.documentsEmbedded = base.documentsEmbedded;
    live.vectorRowsPerEmbeddedDoc = base.vectorRowsPerEmbeddedDoc;
    live.postIngestQueued = base.postIngestQueued;
    live.postIngestInflight = base.postIngestInflight;
    live.searchActive = base.searchActive;
    live.searchQueued = base.searchQueued;
    live.searchExecuted = base.searchExecuted;
    live.requestsProcessed = base.requestsProcessed;
    live.postIngestProcessed = base.postIngestProcessed;
    live.postIngestFailed = base.postIngestFailed;
    live.repairBatchesAttempted = base.repairBatchesAttempted;
    live.repairEmbeddingsGenerated = base.repairEmbeddingsGenerated;
    live.casDedupSavedBytes = base.casDedupSavedBytes;
    live.lifetimeTotals = base.lifetimeTotals;
    try {
        if (auto mr = services_->getMetadataRepo()) {
            live.documentsTotal = mr->getCachedDocumentCount();
            live.documentsIndexed = mr->getCachedIndexedCount();
            live.documentsContentExtracted = mr->getCachedExtractedCount();
            live.documentsEmbedded = mr->getCachedEmbeddedCount();
        }
        if (auto vdb = services_->getVectorDatabase(); vdb && vdb->isInitialized()) {
            const uint64_t vectorRows = vdb->getVectorCount();
            live.vectorRowsPerEmbeddedDoc =
                live.documentsEmbedded > 0
                    ? static_cast<double>(vectorRows) / static_cast<double>(live.documentsEmbedded)
                    : 0.0;
        }
        if (auto pq = services_->getPostIngestQueue()) {
            live.postIngestQueued = pq->size();
            live.postIngestInflight = pq->totalInFlight();
        }
        live.searchActive = services_->getSearchActiveCount();
        live.searchQueued = services_->getSearchQueuedCount();
        std::optional<std::uint64_t> searchQueries;
        if (auto engine = services_->getSearchEngineSnapshot()) {
            searchQueries = engine->getStatistics().totalQueries.load(std::memory_order_relaxed);
            live.searchExecuted = *searchQueries;
        }
        const auto readout =
            readCumulativeCounts(live.lifetimeSeq, searchQueries, /*hasPreloadedSearch=*/true);
        const auto of = [&readout](LifetimeCounter counter) {
            return readout.sinceStart[static_cast<std::size_t>(counter)];
        };
        live.requestsProcessed = of(LifetimeCounter::Requests);
        live.searchExecuted = of(LifetimeCounter::Searches);
        live.postIngestProcessed = of(LifetimeCounter::PostIngestProcessed);
        live.postIngestFailed = of(LifetimeCounter::PostIngestFailed);
        live.repairBatchesAttempted = of(LifetimeCounter::RepairBatches);
        live.repairEmbeddingsGenerated = of(LifetimeCounter::RepairEmbeddings);
        live.casDedupSavedBytes = of(LifetimeCounter::DedupSavedBytes);
        if (readout.isOpen) {
            live.lifetimeTotals = readout.totals;
        }
    } catch (...) {
        spdlog::debug(
            "[DaemonMetrics] best-effort live atomic overlay failed with unknown exception");
    }
    return live;
}

std::optional<DaemonMetrics::SnapshotView> DaemonMetrics::getSnapshotView(bool detailed) const {
    const auto now = std::chrono::steady_clock::now();
    auto bundle = loadPublishedBundle();
    if (!bundle || !bundle->fast) {
        auto snap = collectAndPublishSnapshot(detailed);
        if (!snap) {
            return std::nullopt;
        }
        SnapshotFreshness freshness;
        freshness.snapshotAgeMs = 0;
        freshness.snapshotStale = false;
        freshness.detailAgeMs = 0;
        freshness.detailStale = !detailed;
        freshness.detailAvailable = detailed;
        LiveCounterOverlay live = collectLiveOverlay(*snap);
        return SnapshotView{std::move(snap), freshness, std::move(live)};
    }

    const auto freshness = evaluateSnapshotFreshness(*bundle, now);
    if (freshness.needsSyncRefresh(detailed)) {
        scheduleBackgroundRefresh(detailed);
    }

    const auto& chosen = (detailed && bundle->detailed) ? bundle->detailed : bundle->fast;
    LiveCounterOverlay live = collectLiveOverlay(*chosen);
    return SnapshotView{chosen, freshness, std::move(live)};
}

std::shared_ptr<const MetricsSnapshot> DaemonMetrics::buildDecoratedSnapshot(bool detailed) const {
    const auto now = std::chrono::steady_clock::now();

    auto bundle = loadPublishedBundle();
    if (!bundle || !bundle->fast) {
        // First call before the polling loop has published: one synchronous
        // collect so callers without a running polling loop (tests) see a
        // fully-populated snapshot. This is bounded — collectSnapshot(false)
        // reads atomics + lifecycle snapshot, no SQLite or search engine.
        return collectAndPublishSnapshot(detailed);
    }

    const auto freshness = evaluateSnapshotFreshness(*bundle, now);
    if (freshness.needsSyncRefresh(detailed)) {
        // Subsequent requests whose cache went stale: return cached (with
        // stale flag surfaced in the response) and kick off an async refresh
        // instead of re-collecting on the IPC request thread. This is the
        // actual starvation path under heavy indexing/repair load where the
        // polling loop falls behind and inline collect would pile more work
        // onto the saturated executor.
        scheduleBackgroundRefresh(detailed);
    }

    const auto& src = (detailed && bundle->detailed) ? *bundle->detailed : *bundle->fast;
    const LiveCounterOverlay live = collectLiveOverlay(src);

    // Zero-copy thread-local cache: when the published bundle, millisecond freshness, and live
    // atomic counters are all unchanged, return the cached immutable shared_ptr without cloning
    // MetricsSnapshot's maps/strings or contending on a shared control block.
    struct DecoratedSlot {
        std::uint64_t instanceId{0};
        std::uint64_t bundleGen{0};
        std::uint64_t snapshotAgeMs{0};
        std::uint64_t detailAgeMs{0};
        bool snapshotStale{false};
        bool detailStale{false};
        bool detailAvailable{false};
        bool hasLive{false};
        std::uint64_t lifetimeSeq{0};
        std::uint64_t docsTotal{0};
        std::uint64_t docsIndexed{0};
        std::uint64_t docsExtracted{0};
        std::uint64_t docsEmbedded{0};
        double vectorRowsPerEmbeddedDoc{0.0};
        std::size_t postIngestQueued{0};
        std::size_t postIngestInflight{0};
        std::uint32_t searchActive{0};
        std::uint32_t searchQueued{0};
        std::uint64_t searchExecuted{0};
        std::shared_ptr<const MetricsSnapshot> snapshot;
    };
    thread_local std::array<DecoratedSlot, 2> tlsSlots{};
    auto& slot = tlsSlots[detailed ? 1 : 0];
    if (slot.snapshot && slot.instanceId == instanceId_ && slot.bundleGen == bundle->generation &&
        slot.snapshotAgeMs == freshness.snapshotAgeMs &&
        slot.detailAgeMs == freshness.detailAgeMs &&
        slot.snapshotStale == freshness.snapshotStale &&
        slot.detailStale == freshness.detailStale &&
        slot.detailAvailable == freshness.detailAvailable && slot.hasLive == live.populated &&
        (!live.populated ||
         (slot.lifetimeSeq == live.lifetimeSeq && slot.docsTotal == live.documentsTotal &&
          slot.docsIndexed == live.documentsIndexed &&
          slot.docsExtracted == live.documentsContentExtracted &&
          slot.docsEmbedded == live.documentsEmbedded &&
          slot.vectorRowsPerEmbeddedDoc == live.vectorRowsPerEmbeddedDoc &&
          slot.postIngestQueued == live.postIngestQueued &&
          slot.postIngestInflight == live.postIngestInflight &&
          slot.searchActive == live.searchActive && slot.searchQueued == live.searchQueued &&
          slot.searchExecuted == live.searchExecuted))) {
        return slot.snapshot;
    }

    MetricsSnapshot out = src;
    if (live.populated) {
        out.documentsTotal = live.documentsTotal;
        out.documentsIndexed = live.documentsIndexed;
        out.documentsContentExtracted = live.documentsContentExtracted;
        out.documentsEmbedded = live.documentsEmbedded;
        out.vectorRowsPerEmbeddedDoc = live.vectorRowsPerEmbeddedDoc;
        out.postIngestQueued = live.postIngestQueued;
        out.postIngestInflight = live.postIngestInflight;
        out.searchActive = live.searchActive;
        out.searchQueued = live.searchQueued;
        out.searchExecuted = live.searchExecuted;
        out.requestsProcessed = live.requestsProcessed;
        out.postIngestProcessed = live.postIngestProcessed;
        out.postIngestFailed = live.postIngestFailed;
        out.repairBatchesAttempted = live.repairBatchesAttempted;
        out.repairEmbeddingsGenerated = live.repairEmbeddingsGenerated;
        out.casDedupSavedBytes = live.casDedupSavedBytes;
        out.lifetimeTotals = live.lifetimeTotals;
    }

    applySnapshotFreshness(out, freshness);
    auto published = std::make_shared<const MetricsSnapshot>(std::move(out));
    slot.instanceId = instanceId_;
    slot.bundleGen = bundle->generation;
    slot.snapshotAgeMs = freshness.snapshotAgeMs;
    slot.detailAgeMs = freshness.detailAgeMs;
    slot.snapshotStale = freshness.snapshotStale;
    slot.detailStale = freshness.detailStale;
    slot.detailAvailable = freshness.detailAvailable;
    slot.hasLive = live.populated;
    slot.lifetimeSeq = live.lifetimeSeq;
    slot.docsTotal = live.documentsTotal;
    slot.docsIndexed = live.documentsIndexed;
    slot.docsExtracted = live.documentsContentExtracted;
    slot.docsEmbedded = live.documentsEmbedded;
    slot.vectorRowsPerEmbeddedDoc = live.vectorRowsPerEmbeddedDoc;
    slot.postIngestQueued = live.postIngestQueued;
    slot.postIngestInflight = live.postIngestInflight;
    slot.searchActive = live.searchActive;
    slot.searchQueued = live.searchQueued;
    slot.searchExecuted = live.searchExecuted;
    slot.snapshot = published;
    return published;
}

void DaemonMetrics::scheduleBackgroundRefresh(bool detailed) const {
    auto& queued = detailed ? detailedRefreshQueued_ : refreshQueued_;
    if (!pollingActive_.load(std::memory_order_acquire)) {
        return;
    }
    if (queued.exchange(true, std::memory_order_acq_rel)) {
        return;
    }
    boost::asio::post(strand_, [lifecycle = polling_]() {
        if (auto* timer = lifecycle->timer.load(std::memory_order_acquire)) {
            timer->cancel();
        }
    });
}

MetricsSnapshot DaemonMetrics::collectSnapshot(bool detailed) const {
    YAMS_ZONE_SCOPED_N("DaemonMetrics::collectSnapshot");
    SnapshotSectionTimer timer(detailed ? "collect.detailed" : "collect.fast");
    MetricsSnapshot out;
    out.version = YAMS_VERSION_STRING;
    populateCommonSnapshot(out, detailed);
    if (detailed) {
        enrichDetailedSnapshot(out);
    }
    populateCumulativeCounts(out);
    return out;
}

void DaemonMetrics::populateReadinessSnapshot(MetricsSnapshot& out) const {
    try {
        // Align boolean readiness with lifecycle readiness rather than bootstrap-only summaries.
        if (lifecycle_) {
            try {
                auto lsnap = lifecycle_->snapshot();
                out.ready = (lsnap.state == LifecycleState::Ready);
            } catch (...) {
                out.ready = false;
            }
        } else {
            out.ready = false;
        }
        out.readinessStates[std::string(readiness::kIpcServer)] =
            state_->readiness.ipcServerReady.load();
        out.readinessStates[std::string(readiness::kContentStore)] =
            state_->readiness.contentStoreReady.load();
        out.readinessStates[std::string(readiness::kDatabase)] =
            state_->readiness.databaseReady.load();
        out.readinessStates[std::string(readiness::kMetadataRepo)] =
            state_->readiness.metadataRepoReady.load();
        out.readinessStates[std::string(readiness::kSearchEngine)] =
            state_->readiness.searchEngineReady.load();
        out.readinessStates[std::string(readiness::kModelProvider)] =
            state_->readiness.modelProviderReady.load();
        out.readinessStates[std::string(readiness::kVectorIndex)] =
            state_->readiness.vectorIndexReady.load();
        out.readinessStates[std::string(readiness::kVectorDb)] =
            state_->readiness.vectorDbReady.load();
        out.readinessStates[std::string(readiness::kVectorDbInitAttempted)] =
            state_->readiness.vectorDbInitAttempted.load();
        out.readinessStates[std::string(readiness::kVectorDbReady)] =
            state_->readiness.vectorDbReady.load();
        out.readinessStates[std::string(readiness::kVectorDbDim)] =
            state_->readiness.vectorDbDim.load() > 0;
        out.readinessStates[std::string(readiness::kPlugins)] =
            state_->readiness.pluginsReady.load();
        out.readinessStates[std::string(readiness::kRepairService)] = out.repairRunning;
        {
            auto topo = services_->getTopologyTelemetrySnapshot();
            out.readinessStates[std::string(readiness::kTopologyArtifactsFresh)] =
                topo.artifactsFresh;
            out.readinessStates[std::string(readiness::kTopologyRebuildRunning)] =
                topo.rebuildRunning;
        }
        if (services_) {
            const auto searchSnapshot = services_->getSearchEngineFsmSnapshot();
            const bool searchReady = searchSnapshot.state == SearchEngineState::Ready;
            out.readinessStates[std::string(readiness::kSearchEngine)] = searchReady;
        }
        // Only include search init progress while not fully ready or when progress < 100%
        const bool searchReady = state_->readiness.searchEngineReady.load();
        const int searchPct = std::clamp<int>(state_->readiness.searchProgress.load(), 0, 100);
        if (!searchReady || searchPct < 100) {
            out.initProgress[std::string(readiness::kSearchEngine)] =
                static_cast<uint8_t>(searchPct);
        }
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }
}

void DaemonMetrics::populateLifecycleSnapshot(MetricsSnapshot& out) const {
    try {
        LifecycleState state = LifecycleState::Unknown;
        std::string lastErr;
        if (lifecycle_) {
            auto s = lifecycle_->snapshot();
            state = s.state;
            lastErr = s.lastError;
        }
        switch (state) {
            case LifecycleState::Ready:
                out.overallStatus = "ready";
                out.lifecycleState = "ready";
                break;
            case LifecycleState::Degraded:
                out.overallStatus = "degraded";
                out.lifecycleState = "degraded";
                break;
            case LifecycleState::Initializing:
                out.overallStatus = "initializing";
                out.lifecycleState = "initializing";
                break;
            case LifecycleState::Starting:
                out.overallStatus = "starting";
                out.lifecycleState = "starting";
                break;
            case LifecycleState::Failed:
                out.overallStatus = "failed";
                out.lifecycleState = "failed";
                break;
            case LifecycleState::Stopping:
                out.overallStatus = "stopping";
                out.lifecycleState = "stopping";
                break;
            case LifecycleState::Stopped:
                out.overallStatus = "stopped";
                out.lifecycleState = "stopped";
                break;
            case LifecycleState::Unknown:
            default:
                out.overallStatus = "initializing";
                out.lifecycleState = "initializing";
                break;
        }
        out.lastError = lastErr;
    } catch (...) {
        out.overallStatus = "initializing";
        out.lifecycleState = "initializing";
    }
}

void DaemonMetrics::populateWorkerPipelineSnapshot(MetricsSnapshot& out) const {
    try {
        if (services_) {
            out.workerThreads = services_->getWorkerThreads();
            out.workerActive = services_->getWorkerActive();
            out.workerQueued = services_->getWorkerQueueDepth();
            if (auto pq = services_->getPostIngestQueue()) {
                out.postIngestThreads = 1; // Strand-based now, conceptually 1 "thread"
                out.postIngestQueued = pq->size();
                out.postIngestInflight = pq->totalInFlight();
                out.postIngestCapacity = pq->capacity();

                // KG backpressure observability
                try {
                    out.postIngestBackpressureRejects = pq->backpressureRejects();
                    std::size_t kgDepth = 0;
                    std::size_t kgCap = 0;
                    out.kgJobsFillRatio = pq->kgFillRatio(&kgDepth, &kgCap);
                    out.kgJobsDepth = kgDepth;
                    out.kgJobsCapacity = kgCap;
                } catch (...) {
                    spdlog::debug(
                        "[DaemonMetrics] best-effort metric probe failed with unknown exception");
                }

                // High-priority post-ingest channel for repair/stuck-doc recovery.
                // Metrics are best-effort: if the channel is disabled (capacity=0) or
                // not created yet, values remain 0.
                try {
                    const std::size_t rpcCap =
                        static_cast<std::size_t>(TuneAdvisor::postIngestRpcQueueMax());
                    out.postIngestRpcCapacity = rpcCap;
                    out.postIngestRpcMaxPerBatch =
                        static_cast<std::size_t>(TuneAdvisor::postIngestRpcMaxPerBatch());
                    if (rpcCap > 0) {
                        auto rpcCh =
                            InternalEventBus::instance()
                                .get_channel<InternalEventBus::PostIngestTask>("post_ingest_rpc");
                        if (rpcCh) {
                            out.postIngestRpcQueued = rpcCh->size_approx();
                        }
                    }
                } catch (...) {
                    spdlog::debug(
                        "[DaemonMetrics] best-effort metric probe failed with unknown exception");
                }
                out.postIngestProcessed = pq->processed();
                out.postIngestFailed = pq->failed();
                out.postIngestLatencyMsEma = pq->latencyMsEma();
                out.postIngestRateSecEma = pq->ratePerSecEma();
                // Per-stage inflight counts
                out.extractionInFlight = pq->extractionInFlight();
                out.kgInFlight = pq->kgInFlight();
                out.entityInFlight = pq->entityInFlight();
                // File/directory add tracking
                out.filesAdded = pq->filesAdded();
                out.directoriesAdded = pq->directoriesAdded();
                out.filesProcessed = pq->filesProcessed();
                out.directoriesProcessed = pq->directoriesProcessed();
                // Per-stage queue depths (approximate, from channel sizes)
                out.kgQueueDepth = pq->kgQueueDepth();
                out.entityQueueDepth = pq->entityQueueDepth();
                out.titleQueueDepth = pq->titleQueueDepth();
                out.titleInFlight = pq->titleInFlight();
                out.titleConcurrencyLimit = PostIngestQueue::maxTitleConcurrent();
                // Dynamic concurrency limits (PBI-05a)
                out.postExtractionLimit = TuneAdvisor::postExtractionConcurrent();
                out.postKgLimit = TuneAdvisor::postKgConcurrent();
                out.postEntityLimit = TuneAdvisor::postEntityConcurrent();
                out.postEmbedLimit = TuneAdvisor::postEmbedConcurrent();
                // Combined enrich (entity+title)
                out.postEnrichLimit =
                    TuneAdvisor::postEntityConcurrent() + TuneAdvisor::postTitleConcurrent();
                out.enrichInflight = pq->entityInFlight() + pq->titleInFlight();
                out.enrichQueueDepth = pq->entityQueueDepth() + pq->titleQueueDepth();
                out.gradientLimitersEnabled = false;
            }
            auto& bus = InternalEventBus::instance();
            out.kgQueued = bus.kgQueued();
            out.kgDropped = bus.kgDropped();
            out.kgConsumed = bus.kgConsumed();
            // Entity extraction metrics (from InternalEventBus counters)
            out.entityQueued = bus.entityQueued();
            out.entityDropped = bus.entityDropped();
            out.entityConsumed = bus.entityConsumed();
            // GC pipeline metrics (from InternalEventBus)
            out.gcQueued = bus.gcQueued();
            out.gcDropped = bus.gcDropped();
            out.gcConsumed = bus.gcConsumed();
            // Entity graph pipeline metrics (from InternalEventBus)
            out.entityGraphQueued = bus.entityGraphQueued();
            out.entityGraphDropped = bus.entityGraphDropped();
            out.entityGraphConsumed = bus.entityGraphConsumed();
        } else {
            out.workerThreads = std::max(1u, TuneAdvisor::hardwareConcurrency());
        }
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }
}

void DaemonMetrics::populateRuntimeCounterSnapshot(MetricsSnapshot& out) const {
    // Session watch status (best-effort)
    try {
        SnapshotSectionTimer timer("runtime.session");
        if (services_) {
            auto appCtx = services_->getAppContext();
            auto sess = yams::app::services::makeSessionService(&appCtx);
            if (sess) {
                auto current = sess->current();
                if (current && !current->empty()) {
                    out.watchSession = *current;
                    out.watchEnabled = sess->watchEnabled(current);
                    out.watchIntervalMs = sess->watchIntervalMs(current);
                    if (out.watchEnabled) {
                        auto pinned = sess->getPinnedPatterns(current);
                        if (!pinned.empty()) {
                            out.watchRoot = pinned.front();
                        }
                    }
                }
            }
        }
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }

    // FSM transport metrics (best-effort)
    try {
        SnapshotSectionTimer timer("runtime.fsm");
        auto fsnap = FsmMetricsRegistry::instance().snapshot();
        out.fsmTransitions = fsnap.transitions;
        out.fsmHeaderReads = fsnap.headerReads;
        out.fsmPayloadReads = fsnap.payloadReads;
        out.fsmPayloadWrites = fsnap.payloadWrites;
        out.fsmBytesSent = fsnap.bytesSent;
        out.fsmBytesReceived = fsnap.bytesReceived;
        out.fsmTimeouts = fsnap.timeouts;
        out.fsmRetries = fsnap.retries;
        out.fsmErrors = fsnap.errors;
        out.ipcPoolSize = fsnap.ipcPoolSize;
        out.ioPoolSize = fsnap.ioPoolSize;
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }

    // ResourceGovernor metrics (direct query)
    try {
        SnapshotSectionTimer timer("runtime.governor");
        auto govSnap = ResourceGovernor::instance().getSnapshot();
        out.governorRssBytes = govSnap.rssBytes;
        out.governorBudgetBytes = govSnap.memoryBudgetBytes;
        out.governorPressureLevel = static_cast<uint8_t>(govSnap.level);
        out.governorHeadroomPct = static_cast<uint8_t>(govSnap.scalingHeadroom * 100.0);
        if (govSnap.timestamp.time_since_epoch().count() != 0) {
            out.hostPressureSource = std::string(hostPressureSourceName(govSnap.host.source));
            out.hostPressureElevated = govSnap.hostPressureElevated;
            out.hostCpuPressurePct = govSnap.host.cpuSomeAvg10;
            out.hostIoPressurePct = govSnap.host.ioSomeAvg10;
            out.hostMemoryPressurePct = govSnap.host.memorySomeAvg10;
            out.hostLoadPerCpu = govSnap.host.loadPerCpu;
            out.deferredBackgroundWork.clear();
            for (std::size_t i = 0; i < kDeferrableWorkKinds; ++i) {
                if ((govSnap.deferredWorkMask & (1u << i)) == 0) {
                    continue;
                }
                if (!out.deferredBackgroundWork.empty()) {
                    out.deferredBackgroundWork += ',';
                }
                out.deferredBackgroundWork += deferrableWorkName(static_cast<DeferrableWork>(i));
            }
        }
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }

    // ONNX concurrency metrics (direct query)
    try {
        SnapshotSectionTimer timer("runtime.onnx");
        auto onnxSnap = OnnxConcurrencyRegistry::instance().snapshot();
        out.onnxTotalSlots = onnxSnap.totalSlots;
        out.onnxUsedSlots = onnxSnap.usedSlots;
        out.onnxGlinerUsed = onnxSnap.lanes[static_cast<size_t>(OnnxLane::Gliner)].used;
        out.onnxEmbedUsed = onnxSnap.lanes[static_cast<size_t>(OnnxLane::Embedding)].used;
        out.onnxRerankerUsed = onnxSnap.lanes[static_cast<size_t>(OnnxLane::Reranker)].used;
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }

    // DatabaseManager metrics
    try {
        if (services_) {
            SnapshotSectionTimer timer("runtime.db_pools");
            if (auto* dbm = services_->getDatabaseManager()) {
                const auto& dbStats = dbm->getStats();
                out.dbOpenDurationMs = dbStats.openDurationMs.load();
                out.dbMigrationDurationMs = dbStats.migrationDurationMs.load();
                out.dbOpenErrors = dbStats.openErrors.load();
                out.dbMigrationErrors = dbStats.migrationErrors.load();
                out.dbRepositoryInitErrors = dbStats.repositoryInitErrors.load();
            }

            if (auto writePool = services_->getWriteConnectionPool()) {
                const auto stats = writePool->getStats();
                out.dbWritePoolAvailable = true;
                out.dbWritePoolTotalConnections = stats.totalConnections;
                out.dbWritePoolAvailableConnections = stats.availableConnections;
                out.dbWritePoolActiveConnections = stats.activeConnections;
                out.dbWritePoolWaitingRequests = stats.waitingRequests;
                out.dbWritePoolMaxObservedWaiting = stats.maxObservedWaiting;
                out.dbWritePoolTotalWaitMicros = stats.totalWaitMicros;
                out.dbWritePoolTimeoutCount = stats.timeoutCount;
                out.dbWritePoolFailedAcquisitions = stats.failedAcquisitions;
                out.dbWritePoolSlowHolders = stats.slowHolderCount;
                out.dbWritePoolMaxHolderMicros = stats.maxHolderMicros;
            }

            if (auto readPool = services_->getReadConnectionPool()) {
                const auto stats = readPool->getStats();
                out.dbReadPoolAvailable = true;
                out.dbReadPoolTotalConnections = stats.totalConnections;
                out.dbReadPoolAvailableConnections = stats.availableConnections;
                out.dbReadPoolActiveConnections = stats.activeConnections;
                out.dbReadPoolWaitingRequests = stats.waitingRequests;
                out.dbReadPoolMaxObservedWaiting = stats.maxObservedWaiting;
                out.dbReadPoolTotalWaitMicros = stats.totalWaitMicros;
                out.dbReadPoolTimeoutCount = stats.timeoutCount;
                out.dbReadPoolFailedAcquisitions = stats.failedAcquisitions;
                out.dbReadPoolSlowHolders = stats.slowHolderCount;
                out.dbReadPoolMaxHolderMicros = stats.maxHolderMicros;
            }
        }
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }

    // WorkCoordinator metrics
    try {
        if (services_) {
            if (auto* wc = services_->getWorkCoordinator()) {
                wc->requestProgressProbe();
                auto wcStats = wc->getStats();
                out.workCoordinatorActiveWorkers = wcStats.activeWorkers;
                out.workCoordinatorRunning = wcStats.isRunning;
                out.workCoordinatorProgressProbesPosted = wcStats.progressProbesPosted;
                out.workCoordinatorProgressProbesCompleted = wcStats.progressProbesCompleted;
                out.workCoordinatorProgressProbeInFlight = wcStats.progressProbeInFlight;
                out.workCoordinatorLastProgressAgeMs = wcStats.lastProgressAgeMs;
            }
            if (auto coordinator = services_->getVectorIndexCoordinator()) {
                const auto checkpoint = coordinator->checkpointSnapshot();
                out.vectorCheckpointPhase = static_cast<uint8_t>(checkpoint.phase);
                out.vectorCheckpointRequests = checkpoint.requests;
                out.vectorCheckpointCoalesced = checkpoint.coalesced;
                out.vectorCheckpointStarted = checkpoint.started;
                out.vectorCheckpointCompleted = checkpoint.completed;
                out.vectorCheckpointTimedOut = checkpoint.timedOut;
                out.vectorCheckpointPostFailures = checkpoint.postFailures;
                out.vectorCheckpointQueuedAgeMs = checkpoint.queuedAgeMs;
                out.vectorCheckpointRunningAgeMs = checkpoint.runningAgeMs;
            }
        }
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }

    // Stream metrics (from StreamMetricsRegistry)
    try {
        auto ssnap = StreamMetricsRegistry::instance().snapshot();
        out.streamTotal = ssnap.totalStreams;
        out.streamBatches = ssnap.batchesEmitted;
        out.streamKeepalives = ssnap.keepalives;
        if (ssnap.ttfbCount > 0) {
            out.streamTtfbAvgMs = ssnap.ttfbSumMs / ssnap.ttfbCount;
        }
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }

    // InternalEventBus metrics (title extraction, FTS5, symbol)
    try {
        auto& bus = InternalEventBus::instance();
        // Embedding preparation fanout (doc-level observability)
        out.embedPreparedDocsQueued = bus.embedPreparedDocsQueued();
        out.embedPreparedChunksQueued = bus.embedPreparedChunksQueued();
        out.embedHashOnlyDocsQueued = bus.embedHashOnlyDocsQueued();
        out.embedPreparedAvgChunksPerDoc =
            safeRatio(out.embedPreparedChunksQueued, out.embedPreparedDocsQueued);
        // Title extraction
        out.titleQueued = bus.titleQueued();
        out.titleDropped = bus.titleDropped();
        out.titleConsumed = bus.titleConsumed();
        // FTS5 indexing (full picture)
        out.fts5Queued = bus.fts5Queued();
        out.fts5Dropped = bus.fts5Dropped();
        out.fts5Consumed = bus.fts5Consumed();
        // Deferred ingestion queue depth
        try {
            auto ch = bus.get_or_create_channel<InternalEventBus::StoreDocumentTask>(
                "store_document_tasks",
                static_cast<std::size_t>(TuneAdvisor::storeDocumentChannelCapacity()));
            out.deferredQueueDepth = ch->size_approx();
        } catch (...) {
            spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
        }
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }

    try {
        auto msnap = MuxMetricsRegistry::instance().snapshot();
        out.muxActiveHandlers = msnap.activeHandlers;
        out.muxQueuedBytes = msnap.queuedBytes;
        out.muxWriterBudgetBytes = msnap.writerBudgetBytes;
        YAMS_PLOT("mux.queued.bytes", static_cast<double>(out.muxQueuedBytes));
        YAMS_PLOT("mux.writer.budget", static_cast<double>(out.muxWriterBudgetBytes));
        // Fallback to a sane non-zero default when snapshot hasn't been initialized yet.
        if (out.muxWriterBudgetBytes == 0) {
            try {
                out.muxWriterBudgetBytes = TuneAdvisor::writerBudgetBytesPerTurn();
            } catch (...) {
                out.muxWriterBudgetBytes = 4096; // last-resort default
            }
        }
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }
    // Shared overload snapshot for retry-after and per-command admission metrics.
    try {
        out.retryAfterMs =
            admission::computeRetryAfterMs(admission::captureSnapshot(services_, state_));
        if (services_) {
            auto searchLoad = services_->getSearchLoadMetrics();
            out.searchActive = searchLoad.active;
            out.searchQueued = searchLoad.queued;
            out.searchExecuted = searchLoad.executed;
            out.searchCacheHitRate = searchLoad.cacheHitRate;
            out.searchAvgLatencyUs = searchLoad.avgLatencyUs;
            out.searchConcurrencyLimit = searchLoad.concurrencyLimit;
        }
        if (state_) {
            const auto adaptiveSearch =
                state_->stats.searchAdaptiveLimit.load(std::memory_order_relaxed);
            if (adaptiveSearch > 0) {
                out.searchConcurrencyLimit = adaptiveSearch;
            }
            out.listActive = state_->stats.listRequestsActive.load(std::memory_order_relaxed);
            out.listRejected = state_->stats.listRequestsRejected.load(std::memory_order_relaxed);
            out.grepActive = state_->stats.grepRequestsActive.load(std::memory_order_relaxed);
            out.grepRejected = state_->stats.grepRequestsRejected.load(std::memory_order_relaxed);
            out.searchRejected =
                state_->stats.searchRequestsRejected.load(std::memory_order_relaxed);
            out.addDeferred = state_->stats.addRequestsDeferred.load(std::memory_order_relaxed);
            out.addRejected = state_->stats.addRequestsRejected.load(std::memory_order_relaxed);
        }
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }
}

void DaemonMetrics::populateResourceVectorSnapshot(MetricsSnapshot& out, bool detailed) const {
    // OS resource hints (fast probes)
    try {
        bool needMemoryFallback = false;
        {
            // Read from cache (no I/O on hot path) when the background polling loop has populated
            // it.
            std::shared_lock lock(cacheMutex_);
            out.memoryUsageMb = cached_.memoryUsageMb;
            out.cpuUsagePercent = cached_.cpuUsagePercent;
            out.memoryBreakdownBytes = cached_.memoryBreakdownBytes;
            out.diagnosticCounters = cached_.diagnosticCounters;
            needMemoryFallback = (out.memoryUsageMb <= 0.0 && out.memoryBreakdownBytes.empty());
        }
        if (needMemoryFallback) {
            const bool includeAllocatorBreakdown =
                (detailed && allocatorBreakdownEnabled()) || mallocStackLoggingEnabled();
            auto memSample = sampleMemoryUsage(includeAllocatorBreakdown, cachedPssKb());
            out.memoryUsageMb = memSample.memoryUsageMb;
            out.memoryBreakdownBytes = std::move(memSample.breakdownBytes);
            out.diagnosticCounters = std::move(memSample.diagnosticCounters);
        }
        if (services_) {
            const auto warnBytes = services_->getConfig().instrumentation.mslStackLogWarnBytes;
            if (warnBytes > 0) {
                out.diagnosticCounters["msl_stack_log_warn_bytes"] = warnBytes;
            }
        }
        out.diagnosticCounters["database_integrity_fast_path"] =
            state_->readiness.databaseIntegrityFastPath.load(std::memory_order_acquire) ? 1u : 0u;
        YAMS_PLOT("daemon.mem.mb", out.memoryUsageMb);
        YAMS_PLOT("daemon.cpu.pct", out.cpuUsagePercent);
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }

    // Vector DB snapshot (size and exact rows when available)
    try {
        if (services_) {
            try {
                out.vectorDbInitAttempted = state_->readiness.vectorDbInitAttempted.load();
                out.vectorDbReady = state_->readiness.vectorDbReady.load();
                out.vectorDbDim = state_->readiness.vectorDbDim.load();
            } catch (...) {
                spdlog::debug(
                    "[DaemonMetrics] best-effort metric probe failed with unknown exception");
            }
            // Do not touch the live VectorDatabase handle on the status path.
            // During startup the vector backend may be rebuilding HNSW under its internal mutex,
            // and even cheap getters can block health checks. Use only cached counters and
            // readiness atomics here so status remains responsive while startup progresses.
            std::size_t liveVectorRows = 0;
            // Exact rows and file size via cached values (updated periodically in background).
            bool needVectorDbSizeFallback = false;
            bool needWalSizeFallback = false;
            {
                std::shared_lock lock(cacheMutex_);
                out.vectorRowsExact = std::max<std::uint64_t>(cachedVectorRows_, liveVectorRows);
                if (hasVectorDbSizeCache_) {
                    out.vectorDbSizeBytes = static_cast<std::size_t>(cachedVectorDbSizeBytes_);
                } else {
                    needVectorDbSizeFallback = true;
                }
                if (hasWalSizeCache_) {
                    out.metadataWalBytes = cachedMetadataWalBytes_;
                    out.vectorWalBytes = cachedVectorWalBytes_;
                } else {
                    needWalSizeFallback = true;
                }
            }
            if (needVectorDbSizeFallback || needWalSizeFallback) {
                try {
                    auto dd = services_->getResolvedDataDir();
                    if (!dd.empty()) {
                        std::error_code ec;
                        if (needVectorDbSizeFallback) {
                            const auto sz = std::filesystem::file_size(dd / "vectors.db", ec);
                            if (!ec) {
                                out.vectorDbSizeBytes = static_cast<std::size_t>(sz);
                            }
                        }
                        if (needWalSizeFallback) {
                            ec.clear();
                            const auto metaWal = std::filesystem::file_size(dd / "yams.db-wal", ec);
                            if (!ec) {
                                out.metadataWalBytes = static_cast<std::uint64_t>(metaWal);
                            }
                            ec.clear();
                            const auto vecWal =
                                std::filesystem::file_size(dd / "vectors.db-wal", ec);
                            if (!ec) {
                                out.vectorWalBytes = static_cast<std::uint64_t>(vecWal);
                            }
                            std::unique_lock lock(cacheMutex_);
                            if (!hasWalSizeCache_) {
                                cachedMetadataWalBytes_ = out.metadataWalBytes;
                                cachedVectorWalBytes_ = out.vectorWalBytes;
                                hasWalSizeCache_ = true;
                            }
                        }
                    }
                } catch (...) {
                    spdlog::debug(
                        "[DaemonMetrics] best-effort metric probe failed with unknown exception");
                }
            }
            // Per-subsystem plots (vector DB rows and file size bytes)
            if (out.vectorRowsExact > 0) {
                YAMS_PLOT("vector.rows", static_cast<double>(out.vectorRowsExact));
            }
            if (out.vectorDbSizeBytes > 0) {
                YAMS_PLOT("vector.db.bytes", static_cast<double>(out.vectorDbSizeBytes));
            }
        }
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }

    // Ensure readinessStates[vector_db] reflects the final vectorDbReady after healing.
    try {
        out.readinessStates[std::string(readiness::kVectorDb)] = out.vectorDbReady;
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }

    // Database init phase + recovery + storage warning. Read under recoveryMutex
    // because the writers in ServiceManager::co_openDatabase / co_migrateDatabase
    // also hold it when mutating these fields.
    try {
        std::lock_guard<std::mutex> lk(state_->readiness.recoveryMutex);
        out.databasePhase = state_->readiness.databasePhase;
        if (state_->readiness.databasePhaseSince.time_since_epoch().count() != 0) {
            out.databasePhaseElapsedMs = static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::steady_clock::now() - state_->readiness.databasePhaseSince)
                    .count());
        }
        out.maintenancePhase = state_->readiness.maintenancePhase;
        if (out.maintenancePhase == maintenance_phase::kIdle) {
            out.maintenancePhaseElapsedMs = 0;
        } else if (state_->readiness.maintenancePhaseSince.time_since_epoch().count() != 0) {
            out.maintenancePhaseElapsedMs = static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::steady_clock::now() - state_->readiness.maintenancePhaseSince)
                    .count());
        }
        out.databaseRecoveredAt = state_->readiness.databaseRecoveredAt;
        out.databaseRecoveredFrom = state_->readiness.databaseRecoveredFrom;
        out.storageWarning = state_->readiness.storageWarning;
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }
}

void DaemonMetrics::populateCommonSnapshot(MetricsSnapshot& out, bool detailed) const {
    const std::string preservedVersion = std::move(out.version);
    out = buildMinimalSnapshot();
    if (!preservedVersion.empty()) {
        out.version = preservedVersion;
    }

    {
        SnapshotSectionTimer timer("readiness");
        populateReadinessSnapshot(out);
    }
    {
        SnapshotSectionTimer timer("lifecycle");
        populateLifecycleSnapshot(out);
    }
    {
        SnapshotSectionTimer timer("worker_pipeline");
        populateWorkerPipelineSnapshot(out);
    }
    {
        SnapshotSectionTimer timer("runtime_counters");
        populateRuntimeCounterSnapshot(out);
    }
    {
        SnapshotSectionTimer timer("resource_vector");
        populateResourceVectorSnapshot(out, detailed);
    }

    SnapshotSectionTimer tailTimer("service_states");
    // Centralized service states
    try {
        if (services_) {
            // Content store / metadata repo
            auto cs = services_->getContentStore();
            auto mr = services_->getMetadataRepo();
            out.serviceContentStore = cs ? "running" : "unavailable";
            out.serviceMetadataRepo = mr ? "running" : "unavailable";
            // Content store diagnostics
            try {
                auto dd = services_->getResolvedDataDir();
                if (!dd.empty()) {
                    out.dataDir = dd.string();
                    out.contentStoreRoot = (dd / "storage").string();
                }
            } catch (...) {
                spdlog::debug(
                    "[DaemonMetrics] best-effort metric probe failed with unknown exception");
            }
            try {
                out.logFile = services_->getResolvedLogFilePath().string();
            } catch (...) {
                spdlog::debug(
                    "[DaemonMetrics] best-effort metric probe failed with unknown exception");
            }
            try {
                out.metadataDbPath = services_->getMetadataDatabasePath();
            } catch (...) {
                spdlog::debug(
                    "[DaemonMetrics] best-effort metric probe failed with unknown exception");
            }
            try {
                out.vectorDbPath = services_->getVectorDatabasePath();
            } catch (...) {
                spdlog::debug(
                    "[DaemonMetrics] best-effort metric probe failed with unknown exception");
            }
            try {
                out.contentStoreError = services_->getContentStoreError();
            } catch (...) {
                spdlog::debug(
                    "[DaemonMetrics] best-effort metric probe failed with unknown exception");
            }
            {
                std::shared_lock lock(cacheMutex_);
                out.documentsTotal = cachedDocumentsTotal_;
                out.documentsIndexed = cachedDocumentsIndexed_;
                out.documentsContentExtracted = cachedDocumentsExtracted_;
                out.documentsEmbedded = cachedDocumentsEmbedded_;
                out.vectorRowsPerEmbeddedDoc =
                    safeRatio(cachedVectorRows_, cachedDocumentsEmbedded_);
            }
            // FTS5 orphan scan metrics from InternalEventBus
            try {
                auto& bus = InternalEventBus::instance();
                out.fts5OrphansDetected = bus.orphansDetected();
                out.fts5OrphansRemoved = bus.orphansRemoved();

                // FTS5 failure breakdown
                out.fts5FailNoDoc = bus.fts5FailNoDoc();
                out.fts5FailExtraction = bus.fts5FailExtraction();
                out.fts5FailIndex = bus.fts5FailIndex();
                out.fts5FailException = bus.fts5FailException();

                // Convert epoch ms to ISO8601 timestamp
                uint64_t epochMs = bus.lastOrphanScanEpochMs();
                if (epochMs > 0) {
                    auto tp =
                        std::chrono::system_clock::time_point(std::chrono::milliseconds(epochMs));
                    std::time_t tt = std::chrono::system_clock::to_time_t(tp);
                    std::tm tm;
#ifdef _WIN32
                    ::gmtime_s(&tm, &tt);
#else
                    ::gmtime_r(&tt, &tm);
#endif
                    std::ostringstream oss;
                    oss << std::put_time(&tm, "%Y-%m-%dT%H:%M:%SZ");
                    out.lastOrphanScanTime = oss.str();
                }
            } catch (...) {
                spdlog::debug(
                    "[DaemonMetrics] best-effort metric probe failed with unknown exception");
            }
            // Checkpoint manager stats (PBI-090)
            try {
                if (auto* cm = services_->getCheckpointManager()) {
                    out.checkpointVectorCount = cm->vectorCheckpointCount();
                    out.checkpointErrorCount = cm->checkpointErrorCount();

                    auto epochToIso = [](uint64_t epochMs) -> std::string {
                        if (epochMs == 0)
                            return "";
                        auto tp = std::chrono::system_clock::time_point(
                            std::chrono::milliseconds(epochMs));
                        std::time_t tt = std::chrono::system_clock::to_time_t(tp);
                        std::tm tm;
#ifdef _WIN32
                        ::gmtime_s(&tm, &tt);
#else
                        ::gmtime_r(&tt, &tm);
#endif
                        std::ostringstream oss;
                        oss << std::put_time(&tm, "%Y-%m-%dT%H:%M:%SZ");
                        return oss.str();
                    };

                    out.lastVectorCheckpointTime = epochToIso(cm->lastVectorCheckpointEpoch());
                }
            } catch (...) {
                spdlog::debug(
                    "[DaemonMetrics] best-effort metric probe failed with unknown exception");
            }
            // Content store stats and sizes (logical always, deep stats when detailed)
            static const bool disableStoreStats =
                yams::config::read_env_bool("YAMS_DISABLE_STORE_STATS").valueOr(false);
            if (cs) {
                // Read cached ContentStore stats. cs->getStats() triggers a
                // full-table scan on block_references; caching it at DaemonMetrics
                // keeps the polling strand responsive. Refresh is dispatched
                // off-strand via dispatchStoreStatsRefresh().
                CachedStoreStats ss;
                bool needsRefresh = false;
                {
                    const auto nowTs = std::chrono::steady_clock::now();
                    std::shared_lock lk(cacheMutex_);
                    ss = cachedStoreStats_;
                    if (!ss.populated) {
                        needsRefresh = true;
                    } else {
                        auto age = std::chrono::duration_cast<std::chrono::milliseconds>(
                                       nowTs - lastStoreStatsAt_)
                                       .count();
                        needsRefresh =
                            (age < 0) || (static_cast<uint32_t>(age) >= storeStatsTtlMs_);
                    }
                }
                if (needsRefresh) {
                    dispatchStoreStatsRefresh();
                }
                if (ss.populated) {
                    out.storeObjects = ss.totalObjects;
                    if (ss.totalUncompressedBytes > 0) {
                        out.logicalBytes = ss.totalUncompressedBytes;
                    } else {
                        out.logicalBytes = ss.totalBytes;
                    }
                    out.casUniqueRawBytes = ss.totalBytes;
                    out.casDedupSavedBytes = ss.deduplicatedBytes;
                    out.casCompressSavedBytes = ss.compressionSaved;
                    if (detailed && !disableStoreStats) {
                        out.uniqueBlocks = ss.uniqueBlocks;
                        out.deduplicatedBytes = ss.deduplicatedBytes;
                        out.compressionRatio = ss.dedupRatio;
                    }
                }
            }
            if (detailed) {
                try {
                    std::filesystem::path dataDirForVolume;
                    {
                        std::shared_lock lk(cacheMutex_);
                        out.physicalBytes = lastPhysicalBytes_;
                        out.casPhysicalBytes = cached_.casPhysicalBytes;
                        out.metadataPhysicalBytes = cached_.metadataPhysicalBytes;
                        out.indexPhysicalBytes = cached_.indexPhysicalBytes;
                        out.vectorPhysicalBytes = cached_.vectorPhysicalBytes;
                        out.logsTmpPhysicalBytes = cached_.logsTmpPhysicalBytes;
                        out.physicalTotalBytes = cached_.physicalTotalBytes;
                        out.physicalScanPending = lastPhysicalAt_.time_since_epoch().count() == 0;
                    }
                    if (services_) {
                        dataDirForVolume = services_->getResolvedDataDir();
                        const auto& policy = services_->getConfig().diskPressure;
                        out.storageWriteAdmissionBytes = policy.minimumWriteAdmissionBytes;
                        out.storageEmergencyReserveBytes = policy.emergencyReserveBytes;
                        out.storageWarningFreePercentBp = static_cast<std::uint32_t>(
                            std::lround(policy.warningFreePercent * 100.0));
                        const auto observed = storage::inspectDiskPressure(
                            dataDirForVolume / "storage", policy, storage::probeDiskSpace);
                        if (observed) {
                            out.storageCapacityBytes = observed.value().space.capacityBytes;
                            out.storageAvailableBytes = observed.value().space.availableBytes;
                            out.storagePressureLevel =
                                static_cast<std::uint8_t>(observed.value().level);
                        }
                    }
                    if (const auto volumeUsed = queryVolumeUsedBytes(dataDirForVolume)) {
                        out.volumeUsedBytes = volumeUsed;
                    }
                } catch (...) {
                    spdlog::debug(
                        "[DaemonMetrics] best-effort metric probe failed with unknown exception");
                }
            }
            // Search engine and reason when unavailable
            if (services_->getSearchEngineSnapshot()) {
                out.serviceSearchEngine = "available";
            } else {
                out.serviceSearchEngine = "unavailable";
                std::string reason;
                try {
                    if (!state_->readiness.databaseReady.load())
                        reason = "database_not_ready";
                    else if (!state_->readiness.metadataRepoReady.load())
                        reason = "metadata_repo_not_ready";
                    else if (!state_->readiness.searchEngineReady.load())
                        reason = "search_engine_not_built";
                    else
                        reason = "not_initialized";
                } catch (...) {
                    spdlog::debug(
                        "[DaemonMetrics] best-effort metric probe failed with unknown exception");
                }
                out.searchEngineReason = reason;
            }
        }
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }
    // Resolved data dir
    try {
        if (services_) {
            auto dd = services_->getResolvedDataDir();
            if (!dd.empty())
                out.dataDir = dd.string();
        }
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }

    // Embedding runtime details (best-effort)
    try {
        if (services_) {
            const auto embeddingPolicy = services_->getResolvedEmbeddingConfig();
            auto provider = services_->getModelProvider();
            if (provider) {
                try {
                    out.embeddingAvailable = provider->isAvailable();
                } catch (...) {
                    out.embeddingAvailable = false;
                }
                try {
                    std::string modelName = services_->getEmbeddingModelName();
                    if (!modelName.empty()) {
                        out.embeddingDim =
                            static_cast<uint32_t>(provider->getEmbeddingDim(modelName));
                    }
                } catch (...) {
                    spdlog::debug(
                        "[DaemonMetrics] best-effort metric probe failed with unknown exception");
                }
            }
            // Backend label and model details. Before a provider is active, report the immutable
            // startup policy instead of an unrelated ambient re-resolution.
            out.embeddingModel = services_->getEmbeddingModelName();
            if (out.embeddingModel.empty() && embeddingPolicy) {
                out.embeddingModel = embeddingPolicy->preferredModel;
            }
            try {
                auto prov = services_->getModelProvider();
                if (prov && prov->isAvailable()) {
                    out.embeddingBackend = std::string("plugin:") + prov->getProviderName();
                    // Try to get model path via provider v1.2 JSON
                    if (!out.embeddingModel.empty()) {
                        try {
                            if (auto mi = prov->getModelInfo(out.embeddingModel)) {
                                out.embeddingModelPath = mi.value().path;
                                if (out.embeddingDim == 0 && mi.value().embeddingDim > 0)
                                    out.embeddingDim =
                                        static_cast<uint32_t>(mi.value().embeddingDim);
                            }
                        } catch (...) {
                            spdlog::debug("[DaemonMetrics] best-effort metric probe failed with "
                                          "unknown exception");
                        }
                    }
                    // Best-effort local model path resolution
                    if (out.embeddingModelPath.empty() && !out.embeddingModel.empty()) {
                        try {
                            if (services_) {
                                namespace fs = std::filesystem;
                                fs::path p = services_->getResolvedDataDir() / "models" /
                                             out.embeddingModel / "model.onnx";
                                std::error_code ec;
                                if (fs::exists(p, ec))
                                    out.embeddingModelPath = p.string();
                            }
                        } catch (...) {
                            spdlog::debug("[DaemonMetrics] best-effort metric probe failed with "
                                          "unknown exception");
                        }
                    }
                } else {
                    out.embeddingBackend = embeddingPolicy ? embeddingPolicy->backend : "unknown";
                }
            } catch (...) {
                spdlog::debug(
                    "[DaemonMetrics] best-effort metric probe failed with unknown exception");
            }
            if (out.embeddingDim == 0 && embeddingPolicy && embeddingPolicy->dimension) {
                out.embeddingDim = static_cast<std::uint32_t>(*embeddingPolicy->dimension);
            }
        }
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }

    // Add component-level memory where available (provider, vector index)
    try {
        if (services_) {
            std::uint64_t prov = 0;
            try {
                if (auto mp = services_->getModelProvider()) {
                    prov = static_cast<std::uint64_t>(mp->getMemoryUsage());
                }
            } catch (...) {
                spdlog::debug(
                    "[DaemonMetrics] best-effort metric probe failed with unknown exception");
            }
            if (prov > 0)
                out.memoryBreakdownBytes["provider_bytes"] = prov;

            // Vector memory is reported by VectorDatabase (sqlite-vec).
        }
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }

    // Vector diagnostics (uses non-blocking cached snapshots)
    try {
        auto d =
            yams::daemon::dispatch::collect_vector_diag(const_cast<ServiceManager*>(services_));
        out.vectorEmbeddingsAvailable = d.embeddingsAvailable;
        out.vectorScoringEnabled = d.scoringEnabled;
        out.searchEngineBuildReason = d.buildReason;
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }
}

void DaemonMetrics::enrichDetailedSnapshot(MetricsSnapshot& out) const {
    try {
        if (services_) {
            auto metaRepo = services_->getMetadataRepo();
            if (metaRepo) {
                auto statsResult = metaRepo->getCorpusStats();
                if (statsResult) {
                    const auto& stats = statsResult.value();
                    auto now = std::chrono::steady_clock::now();

                    bool needsRefresh = false;
                    {
                        std::shared_lock tunerLock(tunerCacheMutex_);
                        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                                           now - lastTunerStateAt_)
                                           .count();
                        needsRefresh =
                            (elapsed > tunerStateTtlMs_) ||
                            (static_cast<uint64_t>(stats.docCount) != cachedTunerDocCount_);
                    }

                    if (needsRefresh) {
                        yams::search::SearchTuner tuner(stats);
                        auto newState = yams::search::tuningStateToString(tuner.currentState());
                        auto newReason = tuner.stateReason();
                        std::map<std::string, double> newParams;

                        if (auto engine = services_->getSearchEngineSnapshot()) {
                            const auto& cfg = engine->getConfig();
                            newParams["rrf_k"] = static_cast<double>(cfg.rrfK);
                            newParams["text_weight"] = static_cast<double>(cfg.textWeight);
                            newParams["simeon_text_weight"] =
                                static_cast<double>(cfg.simeonTextWeight);
                            newParams["vector_weight"] = static_cast<double>(cfg.vectorWeight);
                            newParams["entity_vector_weight"] =
                                static_cast<double>(cfg.entityVectorWeight);
                            newParams["path_tree_weight"] = static_cast<double>(cfg.pathTreeWeight);
                            newParams["kg_weight"] = static_cast<double>(cfg.kgWeight);
                            newParams["tag_weight"] = static_cast<double>(cfg.tagWeight);
                            newParams["metadata_weight"] = static_cast<double>(cfg.metadataWeight);
                            newParams["similarity_threshold"] =
                                static_cast<double>(cfg.similarityThreshold);
                            newParams["enable_graph_rerank"] = cfg.enableGraphRerank ? 1.0 : 0.0;
                            newParams["graph_rerank_topn"] =
                                static_cast<double>(cfg.graphRerankTopN);
                            newParams["graph_rerank_weight"] =
                                static_cast<double>(cfg.graphRerankWeight);
                            newParams["graph_rerank_max_boost"] =
                                static_cast<double>(cfg.graphRerankMaxBoost);
                            newParams["graph_rerank_min_signal"] =
                                static_cast<double>(cfg.graphRerankMinSignal);
                            newParams["graph_community_weight"] =
                                static_cast<double>(cfg.graphCommunityWeight);
                            newParams["kg_max_results"] = static_cast<double>(cfg.kgMaxResults);
                            newParams["graph_scoring_budget_ms"] =
                                static_cast<double>(cfg.graphScoringBudgetMs);
                        } else {
                            const auto& p = tuner.getParams();
                            newParams["rrf_k"] = static_cast<double>(p.rrfK);
                            newParams["text_weight"] = static_cast<double>(p.weights.text.value);
                            newParams["simeon_text_weight"] =
                                static_cast<double>(p.weights.simeonText.value);
                            newParams["vector_weight"] =
                                static_cast<double>(p.weights.vector.value);
                            newParams["entity_vector_weight"] =
                                static_cast<double>(p.weights.entityVector.value);
                            newParams["path_tree_weight"] =
                                static_cast<double>(p.weights.pathTree.value);
                            newParams["kg_weight"] = static_cast<double>(p.weights.kg.value);
                            newParams["tag_weight"] = static_cast<double>(p.weights.tag.value);
                            newParams["metadata_weight"] =
                                static_cast<double>(p.weights.metadata.value);
                            newParams["similarity_threshold"] =
                                static_cast<double>(p.similarityThreshold);
                            newParams["enable_graph_rerank"] = p.enableGraphRerank ? 1.0 : 0.0;
                            newParams["graph_rerank_topn"] = static_cast<double>(p.graphRerankTopN);
                            newParams["graph_rerank_weight"] =
                                static_cast<double>(p.graphRerankWeight);
                            newParams["graph_rerank_max_boost"] =
                                static_cast<double>(p.graphRerankMaxBoost);
                            newParams["graph_rerank_min_signal"] =
                                static_cast<double>(p.graphRerankMinSignal);
                            newParams["graph_community_weight"] =
                                static_cast<double>(p.graphCommunityWeight);
                            newParams["kg_max_results"] = static_cast<double>(p.kgMaxResults);
                            newParams["graph_scoring_budget_ms"] =
                                static_cast<double>(p.graphScoringBudgetMs);
                        }

                        std::unique_lock tunerLock(tunerCacheMutex_);
                        cachedTuningState_ = std::move(newState);
                        cachedTuningReason_ = std::move(newReason);
                        cachedTuningParams_ = std::move(newParams);
                        cachedTunerDocCount_ = stats.docCount;
                        lastTunerStateAt_ = now;
                    }

                    auto engine = services_->getSearchEngineSnapshot();
                    {
                        std::shared_lock tunerLock(tunerCacheMutex_);
                        out.searchTuningState = cachedTuningState_;
                        out.searchTuningReason = cachedTuningReason_;
                        if (!engine) {
                            out.searchTuningParams = cachedTuningParams_;
                        }
                    }

                    if (engine) {
                        const auto& cfg = engine->getConfig();
                        out.searchTuningParams["rrf_k"] = static_cast<double>(cfg.rrfK);
                        out.searchTuningParams["text_weight"] = static_cast<double>(cfg.textWeight);
                        out.searchTuningParams["simeon_text_weight"] =
                            static_cast<double>(cfg.simeonTextWeight);
                        out.searchTuningParams["vector_weight"] =
                            static_cast<double>(cfg.vectorWeight);
                        out.searchTuningParams["entity_vector_weight"] =
                            static_cast<double>(cfg.entityVectorWeight);
                        out.searchTuningParams["path_tree_weight"] =
                            static_cast<double>(cfg.pathTreeWeight);
                        out.searchTuningParams["kg_weight"] = static_cast<double>(cfg.kgWeight);
                        out.searchTuningParams["tag_weight"] = static_cast<double>(cfg.tagWeight);
                        out.searchTuningParams["metadata_weight"] =
                            static_cast<double>(cfg.metadataWeight);
                        out.searchTuningParams["similarity_threshold"] =
                            static_cast<double>(cfg.similarityThreshold);
                        out.searchTuningParams["enable_graph_rerank"] =
                            cfg.enableGraphRerank ? 1.0 : 0.0;
                        out.searchTuningParams["graph_rerank_topn"] =
                            static_cast<double>(cfg.graphRerankTopN);
                        out.searchTuningParams["graph_rerank_weight"] =
                            static_cast<double>(cfg.graphRerankWeight);
                        out.searchTuningParams["graph_rerank_max_boost"] =
                            static_cast<double>(cfg.graphRerankMaxBoost);
                        out.searchTuningParams["graph_rerank_min_signal"] =
                            static_cast<double>(cfg.graphRerankMinSignal);
                        out.searchTuningParams["graph_community_weight"] =
                            static_cast<double>(cfg.graphCommunityWeight);
                        out.searchTuningParams["kg_max_results"] =
                            static_cast<double>(cfg.kgMaxResults);
                        out.searchTuningParams["graph_scoring_budget_ms"] =
                            static_cast<double>(cfg.graphScoringBudgetMs);
                    }
                }
            }
        }
    } catch (...) {
        spdlog::debug("[DaemonMetrics] best-effort metric probe failed with unknown exception");
    }
}

} // namespace yams::daemon
