// ResourceGovernor implementation
// Monitors cumulative resource usage and coordinates graduated pressure responses.

#include <yams/daemon/components/ResourceGovernor.h>

#include <spdlog/spdlog.h>
#include <algorithm>
#include <limits>
#include <thread>
#include <yams/core/assert.hpp>
#include <yams/daemon/components/DaemonMetrics.h>
#include <yams/daemon/components/InternalEventBus.h>
#include <yams/daemon/components/PostIngestQueue.h>
#include <yams/daemon/components/ServiceManager.h>
#include <yams/daemon/components/TuneAdvisor.h>
#include <yams/daemon/ipc/mux_metrics_registry.h>
#include <yams/daemon/resource/model_provider.h>
#include <yams/profiling.h>

#ifdef TRACY_ENABLE
#include <memory>
#include <mutex>
#include <unordered_map>

namespace {
const char* internTracyPlotName(const std::string& name) {
    static std::mutex mutex;
    static std::unordered_map<std::string, std::unique_ptr<std::string>> table;
    std::lock_guard<std::mutex> lock(mutex);
    auto it = table.find(name);
    if (it != table.end()) {
        return it->second->c_str();
    }
    auto stored = std::make_unique<std::string>(name);
    const char* ptr = stored->c_str();
    table.emplace(name, std::move(stored));
    return ptr;
}
} // namespace
#endif

// Platform-specific RSS and CPU reading
#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN 1
#endif
#ifndef NOMINMAX
#define NOMINMAX 1
#endif
// clang-format off
#include <Windows.h>
#include <Psapi.h>
// clang-format on
#elif defined(__APPLE__)
#include <unistd.h>
#include <mach/mach.h>
#else
#include <cstdio>
#include <cstring>
#include <fstream>
#include <sstream>
#include <unistd.h>
#endif

namespace yams::daemon {

namespace {

static inline std::uint64_t now_ns() {
    using namespace std::chrono;
    return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
}

/// Read current process RSS in bytes (cross-platform)
ProcessMemory readProcessMemory() {
    ProcessMemory mem;
#if defined(_WIN32)
    PROCESS_MEMORY_COUNTERS_EX pmc{};
    if (GetProcessMemoryInfo(GetCurrentProcess(), reinterpret_cast<PROCESS_MEMORY_COUNTERS*>(&pmc),
                             sizeof(pmc))) {
        mem.rssBytes = pmc.WorkingSetSize;
    }
#elif defined(__APPLE__)
    task_vm_info_data_t info;
    mach_msg_type_number_t count = TASK_VM_INFO_COUNT;
    if (task_info(mach_task_self(), TASK_VM_INFO, (task_info_t)&info, &count) == KERN_SUCCESS) {
        mem.rssBytes = info.resident_size;
    }
#else
    // Linux: VmRSS / RssAnon / RssFile from /proc/self/status (O(1); no VMA walk)
    std::FILE* file = std::fopen("/proc/self/status", "r");
    if (!file) {
        return mem;
    }
    std::string text;
    char buf[4096];
    size_t n = 0;
    while ((n = std::fread(buf, 1, sizeof(buf), file)) > 0) {
        text.append(buf, n);
        if (n < sizeof(buf)) {
            break; // EOF or error; another read would be undefined for the stream
        }
    }
    std::fclose(file);
    mem = parseProcStatusMemory(text);
#endif
    return mem;
}

/// Read CPU usage percent for the current process using delta-based calculation.
/// Percent is relative to total system capacity (all CPUs). A single fully utilized
/// core on a 4-core system will report ~25%.
/// @param lastProcJiffies Previous process CPU ticks (updated on each call)
/// @param lastTotalJiffies Previous total system CPU ticks (updated on each call)
/// @return CPU usage percentage (0-100)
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

    SYSTEM_INFO sysInfo{};
    GetSystemInfo(&sysInfo);
    double pct = (static_cast<double>(dProc) / static_cast<double>(dTotal)) * 100.0;
    return std::clamp(pct, 0.0, 100.0);

#elif defined(__APPLE__)
    // Process CPU time via Mach task info
    task_thread_times_info_data_t thread_info{};
    mach_msg_type_number_t count = TASK_THREAD_TIMES_INFO_COUNT;
    std::uint64_t procJiffies = 0;
    if (task_info(mach_task_self(), TASK_THREAD_TIMES_INFO,
                  reinterpret_cast<task_info_t>(&thread_info), &count) == KERN_SUCCESS) {
        procJiffies =
            (thread_info.user_time.seconds + thread_info.system_time.seconds) * 100 +
            (thread_info.user_time.microseconds + thread_info.system_time.microseconds) / 10000;
    }

    // Total CPU time via host statistics
    host_cpu_load_info_data_t cpu_info{};
    count = HOST_CPU_LOAD_INFO_COUNT;
    std::uint64_t totalJiffies = 0;
    if (host_statistics(mach_host_self(), HOST_CPU_LOAD_INFO,
                        reinterpret_cast<host_info_t>(&cpu_info), &count) == KERN_SUCCESS) {
        totalJiffies = cpu_info.cpu_ticks[CPU_STATE_USER] + cpu_info.cpu_ticks[CPU_STATE_SYSTEM] +
                       cpu_info.cpu_ticks[CPU_STATE_NICE] + cpu_info.cpu_ticks[CPU_STATE_IDLE];
    }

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

#else
    // Linux: read from /proc/stat and /proc/self/stat
    std::uint64_t procJiffies = 0;
    std::uint64_t totalJiffies = 0;

    // Process jiffies from /proc/self/stat (fields 14=utime, 15=stime)
    std::ifstream procStat("/proc/self/stat");
    if (procStat.is_open()) {
        std::string line;
        if (std::getline(procStat, line)) {
            // Skip past comm field (which may contain spaces/parens)
            auto pos = line.rfind(')');
            if (pos != std::string::npos && pos + 2 < line.size()) {
                std::istringstream iss(line.substr(pos + 2));
                std::string field;
                // Fields after ')': state, ppid, pgrp, session, tty_nr, tpgid, flags,
                //                   minflt, cminflt, majflt, cmajflt, utime(14), stime(15)
                for (int i = 0; i < 11 && iss >> field; ++i) {
                } // Skip fields 3-13
                std::uint64_t utime = 0, stime = 0;
                if (iss >> utime >> stime) {
                    procJiffies = utime + stime;
                }
            }
        }
    }

    // Total system jiffies from /proc/stat (first "cpu" line)
    std::ifstream cpuStat("/proc/stat");
    if (cpuStat.is_open()) {
        std::string line;
        while (std::getline(cpuStat, line)) {
            if (line.rfind("cpu ", 0) == 0) {
                std::istringstream iss(line.substr(4));
                std::uint64_t user = 0, nice = 0, system = 0, idle = 0;
                std::uint64_t iowait = 0, irq = 0, softirq = 0, steal = 0;
                iss >> user >> nice >> system >> idle >> iowait >> irq >> softirq >> steal;
                totalJiffies = user + nice + system + idle + iowait + irq + softirq + steal;
                break;
            }
        }
    }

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
#endif
}

} // anonymous namespace

// ============================================================================
// Singleton
// ============================================================================

ProcessMemory parseProcStatusMemory(std::string_view text) noexcept {
    ProcessMemory mem;
    auto value = [&](std::string_view key) -> std::uint64_t {
        std::size_t pos = 0;
        while (pos < text.size()) {
            const std::size_t eol = text.find('\n', pos);
            const std::string_view line = text.substr(
                pos, eol == std::string_view::npos ? std::string_view::npos : eol - pos);
            if (line.substr(0, key.size()) == key) {
                std::uint64_t kb = 0;
                bool digits = false;
                for (char ch : line.substr(key.size())) {
                    if (ch >= '0' && ch <= '9') {
                        kb = kb * 10 + static_cast<std::uint64_t>(ch - '0');
                        digits = true;
                    } else if (digits) {
                        break;
                    }
                }
                return kb * 1024ull;
            }
            if (eol == std::string_view::npos) {
                break;
            }
            pos = eol + 1;
        }
        return 0;
    };
    mem.rssBytes = value("VmRSS:");
    mem.anonBytes = value("RssAnon:");
    mem.fileBytes = value("RssFile:") + value("RssShmem:");
    return mem;
}

double memoryPressureRatio(std::uint64_t rssBytes, std::uint64_t anonBytes,
                           std::uint64_t budgetBytes) noexcept {
    if (budgetBytes == 0) {
        return 0.0;
    }
    const std::uint64_t used = anonBytes > 0 ? anonBytes : rssBytes;
    return static_cast<double>(used) / static_cast<double>(budgetBytes);
}

ResourceGovernor& ResourceGovernor::instance() noexcept {
    static ResourceGovernor inst;
    return inst;
}

ResourceGovernor::ResourceGovernor() {
    // Initialize scaling caps to TuneAdvisor defaults
    updateScalingCaps(ResourcePressureLevel::Normal);
}

// ============================================================================
// Tick Interface
// ============================================================================

ResourceSnapshot ResourceGovernor::tick(ServiceManager* sm) {
    YAMS_ZONE_SCOPED_N("ResourceGovernor::tick");

    if (!TuneAdvisor::enableResourceGovernor()) {
        // Governor disabled - return empty snapshot with Normal level
        hostPressureElevated_.store(false, std::memory_order_release);
        ResourceSnapshot snap{};
        snap.level = ResourcePressureLevel::Normal;
        snap.timestamp = std::chrono::steady_clock::now();
        return snap;
    }

    ResourceSnapshot snap{};
    snap.timestamp = std::chrono::steady_clock::now();

    // Collect metrics from all sources
    collectMetrics(sm, snap);
    collectHostPressure(snap);

    // Update admission control decisions based on CPU with hysteresis
    updateCpuAdmissionControl(snap);

    // Compute pressure level with hysteresis
    ResourcePressureLevel newLevel = computeLevel(snap);
    ResourcePressureLevel oldLevel = currentLevel_.load(std::memory_order_relaxed);

    // Handle level transitions
    if (newLevel != oldLevel) {
        spdlog::info("[ResourceGovernor] Pressure level: {} -> {} (RSS={} MiB, budget={} MiB, "
                     "mem={:.1f}%, CPU={:.1f}%)",
                     pressureLevelName(oldLevel), pressureLevelName(newLevel),
                     snap.rssBytes / (1024ull * 1024ull),
                     snap.memoryBudgetBytes / (1024ull * 1024ull), snap.memoryPressure * 100.0,
                     snap.cpuUsagePercent);

        // Publish caps and their pressure level under one lock. Runtime tuning refreshes use the
        // same lock, so they cannot overwrite Emergency caps with an earlier level.
        {
            std::unique_lock lock(mutex_);
            updateScalingCapsLocked(newLevel);
            currentLevel_.store(newLevel, std::memory_order_release);
        }

        // Trigger level-specific responses
        switch (newLevel) {
            case ResourcePressureLevel::Normal:
                onNormalLevel(sm);
                break;
            case ResourcePressureLevel::Warning:
                onWarningLevel(sm);
                break;
            case ResourcePressureLevel::Critical:
                onCriticalLevel(sm);
                break;
            case ResourcePressureLevel::Emergency:
                onEmergencyLevel(sm);
                break;
        }
    }

    // Keep snapshot level consistent with getPressureLevel() semantics.
    // During startup grace, getPressureLevel() caps values above Warning.
    // Export the same effective level in snapshots to avoid observable mismatch.
    if (startupGraceActive() && newLevel > ResourcePressureLevel::Warning) {
        snap.level = ResourcePressureLevel::Warning;
    } else {
        snap.level = newLevel;
    }

    // Update stored snapshot
    {
        std::unique_lock lock(mutex_);
        lastSnapshot_ = snap;
    }

    return snap;
}

void ResourceGovernor::updateCpuAdmissionControl(const ResourceSnapshot& snap) {
    // Fast path: admission control disabled
    if (!TuneAdvisor::enableResourceGovernor() || !TuneAdvisor::enableAdmissionControl()) {
        cpuAdmissionBlocked_.store(false, std::memory_order_relaxed);
        cpuHighSince_ = {};
        cpuLowSince_ = {};
        return;
    }

    // cpuUsagePercent is 0..100 semantics (percent of total host capacity).
    double cpuPct = snap.cpuUsagePercent;

    const double cpuHighThresh = TuneAdvisor::cpuHighThresholdPercent();
    const auto highHold = std::chrono::milliseconds(TuneAdvisor::cpuAdmissionHighHoldMs());
    const auto lowHold = std::chrono::milliseconds(TuneAdvisor::cpuAdmissionLowHoldMs());
    auto now = snap.timestamp;

    // Above threshold: track high duration; clear low timer.
    if (cpuPct >= cpuHighThresh) {
        if (cpuHighSince_.time_since_epoch().count() == 0) {
            cpuHighSince_ = now;
        }
        cpuLowSince_ = {};

        if (!cpuAdmissionBlocked_.load(std::memory_order_relaxed) &&
            (now - cpuHighSince_) >= highHold) {
            cpuAdmissionBlocked_.store(true, std::memory_order_relaxed);
        }
        return;
    }

    // Below threshold: track low duration; clear high timer.
    cpuHighSince_ = {};
    if (cpuLowSince_.time_since_epoch().count() == 0) {
        cpuLowSince_ = now;
    }

    if (cpuAdmissionBlocked_.load(std::memory_order_relaxed) && (now - cpuLowSince_) >= lowHold) {
        cpuAdmissionBlocked_.store(false, std::memory_order_relaxed);
    }
}

// ============================================================================
// Metric Collection
// ============================================================================

void ResourceGovernor::collectMetrics(ServiceManager* sm, ResourceSnapshot& snap) {
    YAMS_ZONE_SCOPED_N("ResourceGovernor::collectMetrics");

    // Cache /proc reads with a minimum interval to avoid excessive filesystem I/O.
    // Even at 250ms default tick, env-var overrides could lower it; this guarantees
    // at most ~10 /proc opens/sec regardless of tick cadence.
    auto now = std::chrono::steady_clock::now();
    constexpr auto kMinProcInterval = std::chrono::milliseconds(100);

    if (now - lastProcReadTime_ >= kMinProcInterval) {
        const auto mem = readProcessMemory();
        cachedRssBytes_ = mem.rssBytes;
        cachedAnonBytes_ = mem.anonBytes;
        cachedCpuPercent_ = readCpuUsagePercent(lastProcJiffies_, lastTotalJiffies_);
        lastProcReadTime_ = now;
    }

    snap.rssBytes = cachedRssBytes_;
    snap.anonBytes = cachedAnonBytes_;
    snap.memoryBudgetBytes = TuneAdvisor::memoryBudgetBytes();
    snap.cpuUsagePercent = cachedCpuPercent_;

    // Pressure is judged on anonymous memory: file-backed RSS is reclaimable page cache.
    snap.memoryPressure =
        memoryPressureRatio(snap.rssBytes, snap.anonBytes, snap.memoryBudgetBytes);

    // Compute scaling headroom (inverse of pressure, clamped 0-1)
    snap.scalingHeadroom = std::clamp(1.0 - snap.memoryPressure, 0.0, 1.0);

    if (!sm) {
        return;
    }

    // Model dimension
    if (auto provider = sm->getModelProvider()) {
        snap.loadedModels = static_cast<std::uint32_t>(provider->getLoadedModelCount());
        snap.modelMemoryBytes = provider->getMemoryUsage();
    }

    // Worker pool dimensions
    auto ingestMetrics = sm->getIngestMetricsSnapshot();
    snap.ingestWorkers = static_cast<std::uint32_t>(ingestMetrics.active);

    auto searchMetrics = sm->getSearchLoadMetrics();
    snap.searchConcurrency = searchMetrics.active;

    // PostIngestQueue dimensions
    if (auto piq = sm->getPostIngestQueue()) {
        snap.postIngestQueued = piq->size();
        snap.extractionConcurrency = static_cast<std::uint32_t>(piq->extractionInFlight());
        snap.kgConcurrency = static_cast<std::uint32_t>(piq->kgInFlight());
    }

    // InternalEventBus queue depths
    auto& bus = InternalEventBus::instance();
    snap.embedQueued = bus.embedQueued();
    snap.kgQueued = bus.kgQueued();

    // Mux metrics
    auto muxSnap = MuxMetricsRegistry::instance().snapshot();
    snap.muxQueuedBytes =
        (muxSnap.queuedBytes > 0) ? static_cast<std::uint64_t>(muxSnap.queuedBytes) : 0;
    snap.activeIpcHandlers = static_cast<std::uint32_t>(muxSnap.activeHandlers);

    // Connection pool stats
    auto ipcStats = poolStats("ipc");
    snap.dbConnections = ipcStats.current_size;
}

void ResourceGovernor::collectHostPressure(ResourceSnapshot& snap) {
    YAMS_ZONE_SCOPED_N("ResourceGovernor::collectHostPressure");

    if (!TuneAdvisor::hostPressureEnabled()) {
        hostPressureElevated_.store(false, std::memory_order_release);
        snap.host = HostPressureSample{};
        snap.hostPressureElevated = false;
        return;
    }

    bool resampled = false;
    {
        std::unique_lock lock(mutex_);
        if (lastHostSampleTime_ == std::chrono::steady_clock::time_point{} ||
            snap.timestamp - lastHostSampleTime_ >= kMinHostSampleInterval) {
            cachedHostSample_ = hostSampler_ ? hostSampler_() : sampleHostPressure();
            lastHostSampleTime_ = snap.timestamp;
            resampled = true;
        }
        snap.host = cachedHostSample_;
    }

    const bool wasElevated = hostPressureElevated_.load(std::memory_order_acquire);
    bool elevated = wasElevated;
    if (resampled) {
        elevated = ::yams::daemon::hostPressureElevated(
            snap.host, TuneAdvisor::hostPressureThresholds(), wasElevated);
        if (elevated != wasElevated) {
            hostPressureElevated_.store(elevated, std::memory_order_release);
            if (!elevated) {
                // Calm again: nothing is held back any more, whether or not its owner has
                // polled since.
                std::lock_guard deferralLock(deferralMutex_);
                for (auto& gate : deferralGates_) {
                    (void)gate.admit(false, snap.timestamp, std::chrono::milliseconds(1));
                }
                deferredWorkMask_.store(0, std::memory_order_release);
            }
            spdlog::info("[ResourceGovernor] Host pressure {} (source={}, cpu={:.1f}%, io={:.1f}%, "
                         "memory={:.1f}%, load/cpu={:.2f})",
                         elevated ? "elevated" : "cleared",
                         hostPressureSourceName(snap.host.source), snap.host.cpuSomeAvg10,
                         snap.host.ioSomeAvg10, snap.host.memorySomeAvg10, snap.host.loadPerCpu);
        }
    }
    snap.hostPressureElevated = elevated;
    snap.deferredWorkMask = deferredWorkMask_.load(std::memory_order_acquire);
}

bool ResourceGovernor::admitDeferrable(DeferrableWork kind) {
    const auto index = static_cast<std::size_t>(kind);
    YAMS_PRECONDITION(index < kDeferrableWorkKinds, "unknown DeferrableWork kind");
    const bool busy = hostPressureElevated_.load(std::memory_order_acquire);
    const auto maxDeferral = std::chrono::milliseconds(TuneAdvisor::backgroundMaxDeferralMs());
    const auto now = std::chrono::steady_clock::now();

    std::lock_guard lock(deferralMutex_);
    auto& gate = deferralGates_[index];
    const bool wasDeferring = gate.deferring();
    const auto forcedBefore = gate.forcedRuns();
    const bool admitted = gate.admit(busy, now, maxDeferral);

    const auto bit = static_cast<std::uint8_t>(1u << index);
    const auto mask = deferredWorkMask_.load(std::memory_order_relaxed);
    deferredWorkMask_.store(gate.deferring() ? (mask | bit) : (mask & ~bit),
                            std::memory_order_release);

    if (!wasDeferring && gate.deferring()) {
        spdlog::info("[ResourceGovernor] deferring {} while host pressure is elevated "
                     "(max deferral {}s)",
                     deferrableWorkName(kind), maxDeferral.count() / 1000);
    } else if (gate.forcedRuns() != forcedBefore) {
        spdlog::info("[ResourceGovernor] {} waited {}s for host pressure; running one pass",
                     deferrableWorkName(kind), maxDeferral.count() / 1000);
    } else if (wasDeferring && !gate.deferring()) {
        spdlog::info("[ResourceGovernor] resuming {}: host pressure cleared",
                     deferrableWorkName(kind));
    }
    return admitted;
}

std::vector<DeferrableWork> ResourceGovernor::deferredWork() const {
    std::vector<DeferrableWork> out;
    const auto mask = deferredWorkMask_.load(std::memory_order_acquire);
    for (std::size_t i = 0; i < kDeferrableWorkKinds; ++i) {
        if ((mask & (1u << i)) != 0) {
            out.push_back(static_cast<DeferrableWork>(i));
        }
    }
    return out;
}

// ============================================================================
// Pressure Level Computation
// ============================================================================

ResourcePressureLevel ResourceGovernor::computeLevel(const ResourceSnapshot& snap) {
    struct PressurePolicy {
        double warningThreshold;
        double criticalThreshold;
        double emergencyThreshold;
        double cpuHighThreshold;
        double cpuCriticalGap;
        std::uint32_t memoryHysteresisMs;
        std::uint32_t cpuHysteresisMs;
    };
    const auto policy = TuneAdvisor::readConfiguredOverridesSnapshot([] {
        return PressurePolicy{
            TuneAdvisor::memoryWarningThreshold(),   TuneAdvisor::memoryCriticalThreshold(),
            TuneAdvisor::memoryEmergencyThreshold(), TuneAdvisor::cpuHighThresholdPercent(),
            TuneAdvisor::cpuCriticalGapPercent(),    TuneAdvisor::memoryHysteresisMs(),
            TuneAdvisor::cpuLevelHysteresisMs()};
    });

    // Determine raw level based on thresholds
    ResourcePressureLevel rawLevel = ResourcePressureLevel::Normal;

    const double warningThresh = policy.warningThreshold;
    const double criticalThresh = policy.criticalThreshold;
    const double emergencyThresh = policy.emergencyThreshold;

    // Memory-based pressure level
    if (snap.memoryPressure >= emergencyThresh) {
        rawLevel = ResourcePressureLevel::Emergency;
    } else if (snap.memoryPressure >= criticalThresh) {
        rawLevel = ResourcePressureLevel::Critical;
    } else if (snap.memoryPressure >= warningThresh) {
        rawLevel = ResourcePressureLevel::Warning;
    }

    // CPU-based pressure escalation: if CPU is very high, escalate the pressure level
    // This prevents CPU saturation even when memory is fine
    const double cpuHighThresh = policy.cpuHighThreshold;
    const double cpuCriticalGap = policy.cpuCriticalGap;
    const double cpuCriticalThresh = cpuHighThresh + cpuCriticalGap;

    if (snap.cpuUsagePercent >= cpuCriticalThresh) {
        if (snap.embedQueued > 0 && snap.memoryPressure < criticalThresh) {
            rawLevel = std::max(rawLevel, ResourcePressureLevel::Warning);
        } else {
            rawLevel = std::max(rawLevel, ResourcePressureLevel::Critical);
        }
    } else if (snap.cpuUsagePercent >= cpuHighThresh) {
        rawLevel = std::max(rawLevel, ResourcePressureLevel::Warning);
    }

    // Apply hysteresis: require time at a level before transitioning
    // (decoupled from tick interval for consistent behavior at any tick rate)
    const auto hysteresisMs = std::chrono::milliseconds(policy.memoryHysteresisMs);
    const auto cpuHysteresisMs = std::chrono::milliseconds(policy.cpuHysteresisMs);
    // Fix Issue 5 (timing audit): use snap.timestamp instead of calling now() again
    // to avoid drift between the snapshot time and the hysteresis comparison.
    auto now = snap.timestamp;

    if (rawLevel != proposedLevel_) {
        // Level changed - reset timer
        proposedLevel_ = rawLevel;
        proposedLevelSince_ = now;
    }

    auto elapsed = now - proposedLevelSince_;
    ResourcePressureLevel currentLvl = currentLevel_.load(std::memory_order_relaxed);

    if (rawLevel > currentLvl) {
        // Escalating - require hysteresisMs
        if (elapsed >= hysteresisMs) {
            return rawLevel;
        }
        return currentLvl; // Hold at current level
    } else if (rawLevel < currentLvl) {
        // De-escalating:
        // - Memory-driven pressure keeps conservative 2x hysteresis for stability.
        // - CPU-driven pressure uses a shorter CPU-specific hysteresis to avoid
        //   excessive recovery lag and backlog oscillation.
        const bool memoryPressurePresent = snap.memoryPressure >= warningThresh;
        const auto deescalationHold = memoryPressurePresent ? (hysteresisMs * 2) : cpuHysteresisMs;
        if (elapsed >= deescalationHold) {
            return rawLevel;
        }
        return currentLvl; // Hold at current level
    }

    return currentLvl;
}

// ============================================================================
// Scaling Cap Updates
// ============================================================================

void ResourceGovernor::updateScalingCaps(ResourcePressureLevel level) {
    std::unique_lock lock(mutex_);
    updateScalingCapsLocked(level);
}

void ResourceGovernor::updateScalingCapsLocked(ResourcePressureLevel level) {
    auto slowDown = [](std::uint32_t current, std::uint32_t percent) -> std::uint32_t {
        if (current == 0) {
            return 0;
        }
        const std::uint32_t scaled = static_cast<std::uint32_t>(
            (static_cast<std::uint64_t>(current) * percent + 99u) / 100u);
        return std::min(current, std::max(1u, scaled));
    };

    struct ScalingPolicy {
        std::uint32_t ingest;
        std::uint32_t search;
        std::uint32_t list;
        std::uint32_t grep;
        std::uint32_t extraction;
        std::uint32_t kg;
        std::uint32_t enrich;
        std::uint32_t embed;
        std::uint32_t warningScalePercent;
    };
    const auto policy = TuneAdvisor::readConfiguredOverridesSnapshot([] {
        const auto postIngest = TuneAdvisor::postIngestBudgetAll(false);
        return ScalingPolicy{
            TuneAdvisor::maxIngestWorkers(),
            TuneAdvisor::searchConcurrencyLimit(),
            TuneAdvisor::listInflightLimit(),
            TuneAdvisor::grepInflightLimit(),
            postIngest.extraction,
            postIngest.kg,
            std::max({postIngest.symbol, postIngest.entity, postIngest.title}),
            postIngest.embed,
            TuneAdvisor::governorWarningScalePercent(),
        };
    });

    // PBI-081 Phase 3: unified enrich budget covers symbol+entity+title sub-stages.
    const auto defaultIngest = policy.ingest;
    const auto defaultSearch = policy.search;
    const auto defaultList = policy.list;
    const auto defaultGrep = policy.grep;
    const auto defaultExtract = policy.extraction;
    const auto defaultKg = policy.kg;
    const auto defaultEnrich = policy.enrich;
    const auto defaultEmbed = policy.embed;

    switch (level) {
        case ResourcePressureLevel::Normal:
            // Full scaling allowed
            scalingCaps_ = ScalingCaps{
                .ingestWorkers = defaultIngest,
                .searchConcurrency = defaultSearch,
                .listConcurrency = defaultList,
                .grepConcurrency = defaultGrep,
                .extractionConcurrency = defaultExtract,
                .kgConcurrency = defaultKg,
                .enrichConcurrency = defaultEnrich,
                .embedConcurrency = defaultEmbed,
                .allowModelLoads = true,
                .allowNewIngest = true,
            };
            break;

        case ResourcePressureLevel::Warning: {
            // Gentle reduction under Warning to avoid abrupt throughput cliffs.
            // Keep model-load blocking, but retain most pipeline concurrency so
            // gradient limiters can adapt smoothly.
            const std::uint32_t warningScale = policy.warningScalePercent;
            scalingCaps_ = ScalingCaps{
                .ingestWorkers = slowDown(defaultIngest, warningScale),
                .searchConcurrency = slowDown(defaultSearch, warningScale),
                .listConcurrency = slowDown(defaultList, warningScale),
                .grepConcurrency = slowDown(defaultGrep, warningScale),
                .extractionConcurrency = slowDown(defaultExtract, warningScale),
                .kgConcurrency = slowDown(defaultKg, warningScale),
                .enrichConcurrency = slowDown(defaultEnrich, warningScale),
                .embedConcurrency = slowDown(defaultEmbed, warningScale),
                .allowModelLoads = false,
                .allowNewIngest = true,
            };
            break;
        }

        case ResourcePressureLevel::Critical:
            // Minimum concurrency, aggressive reduction.
            // Cap each field to never exceed the Normal allocation so that
            // Critical <= Warning <= Normal holds on small systems.
            scalingCaps_ = ScalingCaps{
                .ingestWorkers = std::min(defaultIngest, 2u),
                .searchConcurrency = std::min(defaultSearch, 2u),
                .listConcurrency = std::min(defaultList, 2u),
                .grepConcurrency = std::min(defaultGrep, 2u),
                .extractionConcurrency = std::min(defaultExtract, 2u),
                .kgConcurrency = std::min(defaultKg, 2u),
                .enrichConcurrency = std::min(defaultEnrich, 2u),
                .embedConcurrency = std::min(defaultEmbed, 1u),
                .allowModelLoads = false,
                .allowNewIngest = true,
            };
            break;

        case ResourcePressureLevel::Emergency:
            // Halt everything possible
            scalingCaps_ = ScalingCaps{
                .ingestWorkers = 1,
                .searchConcurrency = 1,
                .listConcurrency = 1,
                .grepConcurrency = 1,
                .extractionConcurrency = 0,
                .kgConcurrency = 0,
                .enrichConcurrency = 0,
                .embedConcurrency = 0,
                .allowModelLoads = false,
                .allowNewIngest = false,
            };
            break;
    }
}

// ============================================================================
// Admission Control
// ============================================================================

bool ResourceGovernor::canScaleUp(std::string_view dimension, std::uint32_t delta) const {
    if (!TuneAdvisor::enableResourceGovernor()) {
        return true;
    }

    auto level = currentLevel_.load(std::memory_order_relaxed);

    // At Emergency, no scaling allowed
    if (level == ResourcePressureLevel::Emergency) {
        spdlog::debug("[ResourceGovernor] Scale-up denied for {}: emergency pressure", dimension);
        return false;
    }

    // At Critical, only allow if delta is small and we have some headroom
    if (level == ResourcePressureLevel::Critical) {
        std::shared_lock lock(mutex_);
        if (lastSnapshot_.scalingHeadroom < 0.05 || delta > 1) {
            spdlog::debug(
                "[ResourceGovernor] Scale-up denied for {}: critical pressure, headroom={:.1f}%",
                dimension, lastSnapshot_.scalingHeadroom * 100);
            return false;
        }
    }

    return true;
}

bool ResourceGovernor::canLoadModel(std::uint64_t modelSizeBytes) const {
    if (!TuneAdvisor::enableResourceGovernor()) {
        return true;
    }

    std::shared_lock lock(mutex_);

    if (!scalingCaps_.allowModelLoads) {
        spdlog::debug("[ResourceGovernor] Model load denied: pressure level forbids loads");
        return false;
    }

    // Check if model would push us over budget
    const auto currentRss = lastSnapshot_.rssBytes;
    const auto budget = lastSnapshot_.memoryBudgetBytes;
    const auto warningThresh = TuneAdvisor::memoryWarningThreshold();

    if (budget > 0) {
        const double projectedPressure =
            static_cast<double>(currentRss + modelSizeBytes) / static_cast<double>(budget);

        if (projectedPressure >= warningThresh) {
            spdlog::debug("[ResourceGovernor] Model load denied: would exceed warning threshold "
                          "(current={} MiB + model={} MiB = {:.1f}% of budget)",
                          currentRss / (1024ull * 1024ull), modelSizeBytes / (1024ull * 1024ull),
                          projectedPressure * 100);
            return false;
        }
    }

    return true;
}

bool ResourceGovernor::canAdmitWork() const {
    if (!TuneAdvisor::enableResourceGovernor() || !TuneAdvisor::enableAdmissionControl()) {
        return true;
    }

    std::shared_lock lock(mutex_);

    // Memory-based check (existing)
    if (!scalingCaps_.allowNewIngest) {
        return false;
    }

    // CPU-based throttling (with hysteresis): reject new work only after sustained high CPU.
    if (cpuAdmissionBlocked_.load(std::memory_order_relaxed)) {
        const double cpuHighThresh = TuneAdvisor::cpuHighThresholdPercent();
        spdlog::debug(
            "[ResourceGovernor] Throttling admission: sustained CPU at {:.1f}% (threshold {:.0f}%)",
            lastSnapshot_.cpuUsagePercent, cpuHighThresh);
        return false;
    }

    return true;
}

void ResourceGovernor::reportDbLockContention(std::uint64_t dbLockErrors,
                                              std::uint32_t lockThreshold) noexcept {
    std::uint8_t nextLevel = 0;
    if (lockThreshold > 0) {
        if (dbLockErrors > static_cast<std::uint64_t>(lockThreshold) * 2ull) {
            nextLevel = 2;
        } else if (dbLockErrors > lockThreshold) {
            nextLevel = 1;
        }
    }

    const std::uint8_t previous =
        dbLockContentionLevel_.exchange(nextLevel, std::memory_order_relaxed);
    if (previous != nextLevel) {
        if (nextLevel == 2) {
            spdlog::debug("[ResourceGovernor] DB lock contention severe (errors={}, threshold={})",
                          dbLockErrors, lockThreshold);
        } else if (nextLevel == 1) {
            spdlog::debug(
                "[ResourceGovernor] DB lock contention moderate (errors={}, threshold={})",
                dbLockErrors, lockThreshold);
        } else if (previous > 0) {
            spdlog::debug("[ResourceGovernor] DB lock contention cleared (errors={}, threshold={})",
                          dbLockErrors, lockThreshold);
        }
    }
}

std::uint32_t
ResourceGovernor::capKgConcurrencyForDbContention(std::uint32_t requested) const noexcept {
    const auto level = dbLockContentionLevel_.load(std::memory_order_relaxed);
    if (level >= 2) {
        return std::min<std::uint32_t>(requested, 2);
    }
    if (level == 1) {
        return std::min<std::uint32_t>(requested, 4);
    }
    return requested;
}

std::uint32_t
ResourceGovernor::capEmbedConcurrencyForDbContention(std::uint32_t requested) const noexcept {
    const auto level = dbLockContentionLevel_.load(std::memory_order_relaxed);
    if (level >= 2) {
        return std::min<std::uint32_t>(requested, 1);
    }
    if (level == 1) {
        return std::min<std::uint32_t>(requested, 2);
    }
    return requested;
}

std::uint32_t ResourceGovernor::recommendConnectionSlotTarget(
    std::uint32_t currentSlots, std::uint32_t activeConnections, std::uint32_t minSlots,
    std::uint32_t maxSlots, std::uint32_t scaleStep, std::uint32_t hysteresisTicks) noexcept {
    if (currentSlots == 0) {
        connSlotHighTicks_.store(0, std::memory_order_relaxed);
        connSlotLowTicks_.store(0, std::memory_order_relaxed);
        return std::clamp<std::uint32_t>(minSlots, minSlots, maxSlots);
    }

    const double util = static_cast<double>(activeConnections) / static_cast<double>(currentSlots);
    constexpr double highThreshold = 0.80;
    constexpr double lowThreshold = 0.20;

    if (util > highThreshold) {
        const auto highTicks = connSlotHighTicks_.fetch_add(1, std::memory_order_relaxed) + 1;
        connSlotLowTicks_.store(0, std::memory_order_relaxed);
        if (highTicks >= hysteresisTicks) {
            connSlotHighTicks_.store(0, std::memory_order_relaxed);
            std::uint32_t target =
                (currentSlots > (std::numeric_limits<std::uint32_t>::max() - scaleStep))
                    ? currentSlots
                    : static_cast<std::uint32_t>(currentSlots + scaleStep);

            if (TuneAdvisor::enableResourceGovernor() &&
                !canScaleUp("conn_slots", std::max<std::uint32_t>(1u, scaleStep))) {
                target = currentSlots;
            }

            return std::clamp(target, minSlots, maxSlots);
        }
        return currentSlots;
    }

    if (util < lowThreshold && activeConnections > 0) {
        const auto lowTicks = connSlotLowTicks_.fetch_add(1, std::memory_order_relaxed) + 1;
        connSlotHighTicks_.store(0, std::memory_order_relaxed);
        if (lowTicks >= hysteresisTicks) {
            connSlotLowTicks_.store(0, std::memory_order_relaxed);
            std::uint32_t target = (currentSlots > scaleStep)
                                       ? static_cast<std::uint32_t>(currentSlots - scaleStep)
                                       : currentSlots;
            return std::clamp(target, minSlots, maxSlots);
        }
        return currentSlots;
    }

    connSlotHighTicks_.store(0, std::memory_order_relaxed);
    connSlotLowTicks_.store(0, std::memory_order_relaxed);
    return currentSlots;
}

std::uint32_t ResourceGovernor::recommendRetryAfterMs(
    std::uint64_t workerQueued, std::uint64_t maxWorkerQueue, std::int64_t muxQueuedBytes,
    std::uint64_t maxMuxBytes, std::uint64_t activeConnections, std::uint64_t maxActiveConn,
    std::uint64_t postIngestQueued, std::uint64_t postIngestCapacity,
    std::uint32_t controlIntervalMs) const noexcept {
    std::uint32_t base = 0;

    switch (getPressureLevel()) {
        case ResourcePressureLevel::Emergency:
            base = 1200;
            break;
        case ResourcePressureLevel::Critical:
            base = 600;
            break;
        case ResourcePressureLevel::Warning:
            base = 200;
            break;
        case ResourcePressureLevel::Normal:
            base = 0;
            break;
    }

    std::uint32_t extra = 0;

    if (postIngestCapacity > 0 && postIngestQueued >= postIngestCapacity) {
        extra =
            std::max<std::uint32_t>(extra, std::max<std::uint32_t>(50u, controlIntervalMs / 4u));
    }

    if (maxWorkerQueue > 0 && workerQueued > maxWorkerQueue) {
        extra += static_cast<std::uint32_t>(
            std::min<std::uint64_t>(workerQueued - maxWorkerQueue, 1000));
    }

    if (maxMuxBytes > 0 && muxQueuedBytes > 0 &&
        static_cast<std::uint64_t>(muxQueuedBytes) > maxMuxBytes) {
        const auto over = static_cast<std::uint64_t>(muxQueuedBytes) - maxMuxBytes;
        extra +=
            static_cast<std::uint32_t>(std::min<std::uint64_t>(over / (256ULL * 1024ULL), 4000));
    }

    if (maxActiveConn > 0 && activeConnections > maxActiveConn) {
        extra += 200;
    }

    const std::uint32_t retry = base + extra;
    return std::min<std::uint32_t>(retry, 5000u);
}

std::size_t ResourceGovernor::capEmbedJobDocuments(std::size_t requested) const noexcept {
    if (requested == 0) {
        return 0;
    }
    // Pressure already incorporates RSS relative to the daemon memory budget.
    // Use raw pressure, not startup grace: sizing work must not enlarge a job
    // while Emergency admission caps are still in force.
    switch (currentLevel_.load(std::memory_order_acquire)) {
        case ResourcePressureLevel::Normal:
            return requested;
        case ResourcePressureLevel::Warning: {
            const auto percent =
                std::min<std::size_t>(100, TuneAdvisor::governorWarningScalePercent());
            // Ceiling division without overflowing for a maximum-sized request.
            const auto scaled = requested / 100 * percent + (requested % 100 * percent + 99) / 100;
            return std::min(requested, std::max<std::size_t>(1, scaled));
        }
        case ResourcePressureLevel::Critical:
        case ResourcePressureLevel::Emergency:
            return 1;
    }
    return 1;
}

std::uint64_t ResourceGovernor::recommendLexicalCorpusBytes() const noexcept {
    // The simeon lexical enhancement holds the entire corpus text in RAM during
    // its build. Allocate ~6.25% of the daemon's memory budget to it, with a
    // floor of 256 MiB and a ceiling of 4 GiB. Scale down under pressure so a
    // late rebuild does not push us over the warning/critical thresholds.
    const std::uint64_t budget = TuneAdvisor::memoryBudgetBytes();
    if (budget == 0) {
        return 256ULL * 1024ULL * 1024ULL;
    }

    constexpr std::uint64_t kFloor = 256ULL * 1024ULL * 1024ULL;           // 256 MiB
    constexpr std::uint64_t kCeiling = 4ULL * 1024ULL * 1024ULL * 1024ULL; // 4 GiB
    std::uint64_t cap = budget / 16ULL;                                    // 6.25%
    cap = std::clamp<std::uint64_t>(cap, kFloor, kCeiling);

    return scaleBudgetForPressure(cap, kFloor);
}

std::uint64_t ResourceGovernor::scaleBudgetForPressure(std::uint64_t cap,
                                                       std::uint64_t floor) const noexcept {
    switch (getPressureLevel()) {
        case ResourcePressureLevel::Warning:
            return std::max<std::uint64_t>(floor, cap * 3 / 4);
        case ResourcePressureLevel::Critical:
            return std::max<std::uint64_t>(floor, cap / 2);
        case ResourcePressureLevel::Emergency:
            return floor;
        case ResourcePressureLevel::Normal:
            break;
    }
    return cap;
}

std::uint64_t ResourceGovernor::recommendLexicalIndexBytes() const noexcept {
    // Live heap for the BM25 indexes the lexical build holds. 6.25% of the
    // daemon memory budget (peak RSS during the build runs up to 2x that),
    // floor 256 MiB, ceiling 4 GiB. A corpus whose index would not fit stays
    // on FTS5 only.
    const std::uint64_t budget = TuneAdvisor::memoryBudgetBytes();
    constexpr std::uint64_t kFloor = 256ULL * 1024ULL * 1024ULL;           // 256 MiB
    constexpr std::uint64_t kCeiling = 4ULL * 1024ULL * 1024ULL * 1024ULL; // 4 GiB
    if (budget == 0) {
        return kFloor;
    }
    const std::uint64_t cap = std::clamp<std::uint64_t>(budget / 16ULL, kFloor, kCeiling);
    return scaleBudgetForPressure(cap, kFloor);
}

ResourceGovernor::ExtractionBudget ResourceGovernor::recommendExtractionBudget() const noexcept {
    constexpr std::uint64_t kMiB = 1024ULL * 1024ULL;
    constexpr std::uint64_t kPoolFloor = 256 * kMiB;
    constexpr std::uint64_t kPoolCeiling = 8ULL * 1024 * kMiB;
    // Small enough that the floor rarely lifts the total past the pool:
    // that happens only when workers * 8 MiB > pool (33+ workers on the
    // 256 MiB minimum pool).
    constexpr std::uint64_t kPerDocFloor = 8 * kMiB;
    constexpr std::uint32_t kMaxThreadsPerDoc = 8;

    const std::uint32_t workers =
        std::max<std::uint32_t>(1, getScalingCaps().extractionConcurrency);
    const std::uint32_t cores = std::max<std::uint32_t>(1, std::thread::hardware_concurrency());

    ExtractionBudget out;
    out.maxThreads = std::clamp<std::uint32_t>(cores / workers, 1, kMaxThreadsPerDoc);

    const std::uint64_t budget = TuneAdvisor::memoryBudgetBytes();
    const std::uint64_t pool =
        budget == 0 ? kPoolFloor
                    : std::clamp<std::uint64_t>(budget / 8ULL, kPoolFloor, kPoolCeiling);
    out.maxDecompressedBytes =
        scaleBudgetForPressure(std::max<std::uint64_t>(kPerDocFloor, pool / workers), kPerDocFloor);

    switch (getPressureLevel()) {
        case ResourcePressureLevel::Warning:
            out.maxThreads = std::max<std::uint32_t>(1, out.maxThreads / 2);
            break;
        case ResourcePressureLevel::Critical:
        case ResourcePressureLevel::Emergency:
            out.maxThreads = 1;
            break;
        case ResourcePressureLevel::Normal:
            break;
    }
    return out;
}

std::uint64_t ResourceGovernor::recommendVectorRebuildBudgetBytes() const noexcept {
    // The Simeon-PQ rebuild trains a codebook (k-means in float32) and then
    // encodes every vector. Peak working set is dominated by:
    //   training_floats = trainCap * dim * 4
    //   per-row codes   = N * m * 1 byte (negligible vs training)
    // Allocating ~12.5% of the memory budget gives the trainer comfortable
    // room without crowding live retrieval. Floor 256 MiB so the rebuild
    // can always make forward progress; ceiling 6 GiB so a 64 GiB workstation
    // doesn't accidentally let the rebuild monopolize half the box.
    const std::uint64_t budget = TuneAdvisor::memoryBudgetBytes();
    if (budget == 0) {
        return 256ULL * 1024ULL * 1024ULL;
    }

    constexpr std::uint64_t kFloor = 256ULL * 1024ULL * 1024ULL;           // 256 MiB
    constexpr std::uint64_t kCeiling = 6ULL * 1024ULL * 1024ULL * 1024ULL; // 6 GiB
    std::uint64_t cap = budget / 8ULL;                                     // 12.5%
    cap = std::clamp<std::uint64_t>(cap, kFloor, kCeiling);

    return scaleBudgetForPressure(cap, kFloor);
}

std::uint32_t
ResourceGovernor::recommendBackpressureReadPauseMs(std::uint32_t baseMs) const noexcept {
    std::uint32_t delay = std::max<std::uint32_t>(1u, baseMs);
    std::uint32_t multiplier = 1;

    if (!canAdmitWork()) {
        multiplier = std::max<std::uint32_t>(multiplier, 3u);
    }

    switch (getPressureLevel()) {
        case ResourcePressureLevel::Warning:
            multiplier = std::max<std::uint32_t>(multiplier, 2u);
            break;
        case ResourcePressureLevel::Critical:
            multiplier = std::max<std::uint32_t>(multiplier, 4u);
            break;
        case ResourcePressureLevel::Emergency:
            multiplier = std::max<std::uint32_t>(multiplier, 8u);
            break;
        case ResourcePressureLevel::Normal:
            break;
    }

    if (delay > (5000u / multiplier)) {
        return 5000u;
    }
    return delay * multiplier;
}

// ============================================================================
// Pressure Response Actions
// ============================================================================

void ResourceGovernor::onNormalLevel(ServiceManager* sm) {
    spdlog::info("[ResourceGovernor] Normal: restored full scaling capacity");

    // Restore TuneAdvisor queue limits
    TuneAdvisor::setPostIngestQueueMax(1000);

    // Resume all stages (in case coming down from Critical/Emergency)
    if (sm) {
        if (auto piq = sm->getPostIngestQueue()) {
            piq->resumeAll();
        }
    }
}

void ResourceGovernor::onWarningLevel(ServiceManager* sm) {
    spdlog::info("[ResourceGovernor] Warning: capping scaling, blocking model loads");

    // Reduce post-ingest queue capacity to apply backpressure
    TuneAdvisor::setPostIngestQueueMax(500);

    // Resume stages (in case coming down from Critical/Emergency)
    if (sm) {
        if (auto piq = sm->getPostIngestQueue()) {
            piq->resumeAll();
        }
    }
}

void ResourceGovernor::onCriticalLevel(ServiceManager* sm) {
    spdlog::warn("[ResourceGovernor] Critical: minimum concurrency, triggering model eviction");

    // Heavily reduce queue capacity
    TuneAdvisor::setPostIngestQueueMax(100);

    // Pause non-essential stages to reduce memory pressure
    if (sm) {
        if (auto piq = sm->getPostIngestQueue()) {
            piq->pauseStage(PostIngestQueue::Stage::KnowledgeGraph);
            piq->pauseStage(PostIngestQueue::Stage::Symbol);
            piq->pauseStage(PostIngestQueue::Stage::Entity);
            piq->pauseStage(PostIngestQueue::Stage::Title);
            spdlog::info("[ResourceGovernor] Paused non-essential post-ingest stages");
        }
    }

    if (TuneAdvisor::enableProactiveEviction() && sm && canEvict()) {
        std::shared_lock lock(mutex_);
        const double pressure = lastSnapshot_.memoryPressure;
        lock.unlock();

        const bool memoryDriven = pressure >= TuneAdvisor::memoryCriticalThreshold();
        if (memoryDriven) {
            if (auto provider = sm->getModelProvider()) {
                provider->releaseUnusedResources();
                recordEviction();
                spdlog::info(
                    "[ResourceGovernor] Released unused model resources (pressure={:.1f}%)",
                    pressure * 100);
            }
        } else {
            spdlog::debug(
                "[ResourceGovernor] Skipping model eviction (CPU-driven critical, mem={:.1f}%)",
                pressure * 100);
        }
    }

    // Shrink connection pools
    const auto shrunk = shrinkAllPools();
    if (shrunk > 0) {
        spdlog::info("[ResourceGovernor] Shrunk {} dynamic pools under critical pressure", shrunk);
    }
}

void ResourceGovernor::onEmergencyLevel(ServiceManager* sm) {
    spdlog::critical("[ResourceGovernor] EMERGENCY: halting new work, aggressive eviction");

    // Stop accepting new ingest items
    TuneAdvisor::setPostIngestQueueMax(0);

    // Pause ALL stages to stop all processing
    if (sm) {
        if (auto piq = sm->getPostIngestQueue()) {
            piq->pauseAll();
            spdlog::warn("[ResourceGovernor] Paused ALL post-ingest stages (emergency)");
        }
    }

    // Aggressive eviction
    if (TuneAdvisor::enableProactiveEviction() && sm && canEvict()) {
        if (auto provider = sm->getModelProvider()) {
            // Release all non-essential resources
            provider->releaseUnusedResources();
            recordEviction();

            spdlog::warn(
                "[ResourceGovernor] Emergency eviction: released all unused model resources");
        }
    }
}

// ============================================================================
// Scaling Cap Getters
// ============================================================================

std::uint32_t ResourceGovernor::maxIngestWorkers() const {
    if (!TuneAdvisor::enableResourceGovernor()) {
        return TuneAdvisor::maxIngestWorkers();
    }
    std::shared_lock lock(mutex_);
    return scalingCaps_.ingestWorkers;
}

std::uint32_t ResourceGovernor::maxSearchConcurrency() const {
    if (!TuneAdvisor::enableResourceGovernor()) {
        return TuneAdvisor::searchConcurrencyLimit();
    }
    std::shared_lock lock(mutex_);
    return scalingCaps_.searchConcurrency;
}

std::uint32_t ResourceGovernor::maxListConcurrency() const {
    if (!TuneAdvisor::enableResourceGovernor()) {
        return TuneAdvisor::listInflightLimit();
    }
    std::shared_lock lock(mutex_);
    if (scalingCaps_.listConcurrency == 0) {
        return TuneAdvisor::listInflightLimit();
    }
    return scalingCaps_.listConcurrency;
}

std::uint32_t ResourceGovernor::maxGrepConcurrency() const {
    if (!TuneAdvisor::enableResourceGovernor()) {
        return TuneAdvisor::grepInflightLimit();
    }
    std::shared_lock lock(mutex_);
    return scalingCaps_.grepConcurrency;
}

std::uint32_t ResourceGovernor::maxEnrichConcurrency() const {
    if (!TuneAdvisor::enableResourceGovernor()) {
        // Fallback: max of the three sub-stage defaults
        return std::max({TuneAdvisor::postSymbolDefaultConcurrent(),
                         TuneAdvisor::postEntityDefaultConcurrent(),
                         TuneAdvisor::postTitleDefaultConcurrent()});
    }
    std::shared_lock lock(mutex_);
    return scalingCaps_.enrichConcurrency;
}

std::uint32_t ResourceGovernor::maxEmbedConcurrency() const {
    if (!TuneAdvisor::enableResourceGovernor()) {
        return TuneAdvisor::postEmbedConcurrent();
    }
    std::shared_lock lock(mutex_);
    return scalingCaps_.embedConcurrency;
}

std::uint32_t ResourceGovernor::maxExtractionConcurrency() const {
    if (!TuneAdvisor::enableResourceGovernor()) {
        return TuneAdvisor::postExtractionConcurrent();
    }
    std::shared_lock lock(mutex_);
    return scalingCaps_.extractionConcurrency;
}

std::uint32_t ResourceGovernor::maxKgConcurrency() const {
    if (!TuneAdvisor::enableResourceGovernor()) {
        return TuneAdvisor::postKgConcurrent();
    }
    std::shared_lock lock(mutex_);
    return scalingCaps_.kgConcurrency;
}

// ============================================================================
// Observability
// ============================================================================

ResourceSnapshot ResourceGovernor::getSnapshot() const {
    std::shared_lock lock(mutex_);
    return lastSnapshot_;
}

ResourcePressureLevel ResourceGovernor::getPressureLevel() const noexcept {
    auto level = currentLevel_.load(std::memory_order_acquire);
    // During startup grace period, cap at Warning to prevent false Emergency
    // from stalling pollers before metrics are populated.
    if (startupGraceActive() && level > ResourcePressureLevel::Warning) {
        return ResourcePressureLevel::Warning;
    }
    return level;
}

ScalingCaps ResourceGovernor::getScalingCaps() const {
    std::shared_lock lock(mutex_);
    return scalingCaps_;
}

void ResourceGovernor::refreshScalingCaps() {
    std::unique_lock lock(mutex_);
    // Refresh the raw state. getPressureLevel() intentionally masks startup Emergency as Warning
    // for callers, but using that view here would permanently publish permissive Warning caps.
    updateScalingCapsLocked(currentLevel_.load(std::memory_order_acquire));
}

// ============================================================================
// Eviction Cooldown
// ============================================================================

bool ResourceGovernor::canEvict() const {
    auto now = std::chrono::steady_clock::now();
    auto cooldownMs = TuneAdvisor::modelEvictionCooldownMs();
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - lastEvictionTime_);
    return elapsed.count() >= cooldownMs;
}

void ResourceGovernor::recordEviction() {
    lastEvictionTime_ = std::chrono::steady_clock::now();
}

void ResourceGovernor::configurePool(const std::string& component, const PoolConfig& cfg) {
    std::unique_lock lock(mutex_);
    auto it = std::find_if(pools_.begin(), pools_.end(),
                           [&](const auto& pool) { return pool.first == component; });
    if (it == pools_.end()) {
        pools_.push_back({component, PoolEntry{}});
        it = std::prev(pools_.end());
        it->second.size = it->second.cfg.min_size;
        it->second.last_resize_ns = 0;
    }
    auto& entry = it->second;
    entry.cfg = cfg;
    entry.size = std::clamp(entry.size, cfg.min_size, cfg.max_size);
}

std::uint32_t ResourceGovernor::applyPoolDelta(const PoolDelta& delta) {
    std::unique_lock lock(mutex_);
    auto it = std::find_if(pools_.begin(), pools_.end(),
                           [&](const auto& pool) { return pool.first == delta.component; });
    if (it == pools_.end()) {
        pools_.push_back({delta.component, PoolEntry{}});
        it = std::prev(pools_.end());
        it->second.size = it->second.cfg.min_size;
        it->second.last_resize_ns = 0;
    }
    auto& entry = it->second;
    const auto now = now_ns();
    const auto cooldown =
        (delta.cooldown_ms ? delta.cooldown_ms : entry.cfg.cooldown_ms) * 1'000'000ull;

    if (cooldown && (now - entry.last_resize_ns) < cooldown) {
        entry.stats.throttled_on_cooldown++;
#ifdef TRACY_ENABLE
        YAMS_PLOT(internTracyPlotName("pool_" + delta.component + "_throttled"),
                  static_cast<int64_t>(entry.stats.throttled_on_cooldown));
#endif
        return entry.size;
    }

    int target = static_cast<int>(entry.size) + delta.change;
    target = std::max<int>(target, static_cast<int>(entry.cfg.min_size));
    target = std::min<int>(target, static_cast<int>(entry.cfg.max_size));

    if (target == static_cast<int>(entry.size)) {
        entry.stats.rejected_on_cap++;
#ifdef TRACY_ENABLE
        YAMS_PLOT(internTracyPlotName("pool_" + delta.component + "_rejected"),
                  static_cast<int64_t>(entry.stats.rejected_on_cap));
#endif
        return entry.size;
    }

    entry.size = static_cast<std::uint32_t>(target);
    entry.last_resize_ns = now;
    entry.stats.resize_events++;
#ifdef TRACY_ENABLE
    YAMS_PLOT(internTracyPlotName("pool_" + delta.component + "_size"),
              static_cast<int64_t>(entry.size));
    YAMS_PLOT(internTracyPlotName("pool_" + delta.component + "_resizes"),
              static_cast<int64_t>(entry.stats.resize_events));
#endif
    return entry.size;
}

ResourceGovernor::PoolStats ResourceGovernor::poolStats(const std::string& component) const {
    std::shared_lock lock(mutex_);
    auto it = std::find_if(pools_.begin(), pools_.end(),
                           [&](const auto& pool) { return pool.first == component; });
    if (it != pools_.end()) {
        auto stats = it->second.stats;
        stats.current_size = it->second.size;
        return stats;
    }
    return {};
}

std::size_t ResourceGovernor::shrinkAllPools() {
    std::unique_lock lock(mutex_);
    std::size_t shrunkCount = 0;
    const auto now = now_ns();

    for (auto& [name, entry] : pools_) {
        if (entry.size > entry.cfg.min_size) {
            entry.size = entry.cfg.min_size;
            entry.last_resize_ns = now;
            entry.stats.resize_events++;
            shrunkCount++;
#ifdef TRACY_ENABLE
            YAMS_PLOT(internTracyPlotName("pool_" + name + "_size"),
                      static_cast<int64_t>(entry.size));
#endif
        }
    }

    return shrunkCount;
}

} // namespace yams::daemon
