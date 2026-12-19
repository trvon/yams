#pragma once

// ResourceGovernor
// ----------------
// Centralized daemon-scoped resource pressure management. Monitors cumulative
// memory usage across all scaling dimensions and coordinates graduated responses
// to prevent OOM conditions.
//
// Design principles (C++20):
// - Uses concepts for type constraints
// - Designated initializers for snapshot structs
// - constexpr for compile-time constants
// - Singleton pattern with thread-safe access
//
// Integration:
// - Called from TuningManager::tick_once() every ~250ms
// - Gates scaling decisions via canScaleUp(), canLoadModel(), canAdmitWork()
// - Triggers pressure responses via onWarningLevel(), onCriticalLevel(), etc.

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <yams/daemon/components/HostPressure.h>

namespace yams::daemon {

class ServiceManager;

// ============================================================================
// Pressure Levels
// ============================================================================

/// Resource pressure levels with graduated responses
enum class ResourcePressureLevel : std::uint8_t {
    Normal = 0,   // < warning threshold - full operations allowed
    Warning = 1,  // warning-critical range - cap scaling, reduce concurrency
    Critical = 2, // critical-emergency range - evict models, shrink pools
    Emergency = 3 // > emergency threshold - halt new work, aggressive eviction
};

/// Convert pressure level to string for logging
constexpr std::string_view pressureLevelName(ResourcePressureLevel level) noexcept {
    switch (level) {
        case ResourcePressureLevel::Normal:
            return "Normal";
        case ResourcePressureLevel::Warning:
            return "Warning";
        case ResourcePressureLevel::Critical:
            return "Critical";
        case ResourcePressureLevel::Emergency:
            return "Emergency";
    }
    return "Unknown";
}

// ============================================================================
// Resource Snapshot
// ============================================================================

/// Snapshot of ALL managed scaling dimensions at a point in time.
/// Uses designated initializers for clarity at construction sites.
/// Process memory as reported by /proc/self/status (bytes). File-backed RSS (SQLite mmap,
/// page cache) is reclaimable and warms up after load; anonymous RSS is what a leak or
/// allocator retention moves, so memory pressure is judged on anon when the kernel reports it.
struct ProcessMemory {
    std::uint64_t rssBytes{0};
    std::uint64_t anonBytes{0}; // RssAnon; 0 when the kernel does not report it
    std::uint64_t fileBytes{0}; // RssFile + RssShmem
};
/// Parse VmRSS / RssAnon / RssFile / RssShmem (kB lines) from /proc/self/status text.
ProcessMemory parseProcStatusMemory(std::string_view text) noexcept;
/// Pressure ratio: anon over budget when anon is known, else rss over budget; 0 when no budget.
double memoryPressureRatio(std::uint64_t rssBytes, std::uint64_t anonBytes,
                           std::uint64_t budgetBytes) noexcept;

struct ResourceSnapshot {
    // Memory metrics
    std::uint64_t rssBytes{0};          // Current resident set size (anon + file-backed)
    std::uint64_t anonBytes{0};         // Anonymous RSS (heap, anonymous mmap); 0 if unknown
    std::uint64_t memoryBudgetBytes{0}; // Configured memory budget
    double memoryPressure{0.0};         // anonBytes (rssBytes if unknown) / memoryBudgetBytes

    // CPU metrics
    double cpuUsagePercent{0.0}; // Process CPU % across all cores

    // Model dimension
    std::uint32_t loadedModels{0};
    std::uint64_t modelMemoryBytes{0};

    // Worker pool dimensions
    std::uint32_t ingestWorkers{0};
    std::uint32_t searchConcurrency{0};
    std::uint32_t extractionConcurrency{0};
    std::uint32_t kgConcurrency{0};
    std::uint32_t embedConcurrency{0};

    // Queue dimensions
    std::uint64_t postIngestQueued{0};
    std::uint64_t embedQueued{0};
    std::uint64_t kgQueued{0};
    std::uint64_t muxQueuedBytes{0};

    // Connection pool dimensions
    std::uint32_t dbConnections{0};
    std::uint32_t activeIpcHandlers{0};

    // Computed state
    ResourcePressureLevel level{ResourcePressureLevel::Normal};
    std::uint32_t consecutiveWarningTicks{0};
    std::uint32_t consecutiveCriticalTicks{0};
    std::uint32_t consecutiveEmergencyTicks{0};

    // Host-wide pressure (other processes on the machine). Kept separate from `level`: a busy
    // host defers background work but does not throttle foreground requests or model loads.
    HostPressureSample host{};
    bool hostPressureElevated{false};
    // Bit i set = DeferrableWork(i) is currently held back for host pressure.
    std::uint8_t deferredWorkMask{0};

    // Scaling budget remaining (governor can veto scale-up if exhausted)
    // 0.0 = no headroom (at/over budget), 1.0 = full headroom (well under budget)
    double scalingHeadroom{1.0};

    // Timestamp of this snapshot
    std::chrono::steady_clock::time_point timestamp{};
};

// ============================================================================
// Scaling Caps
// ============================================================================

/// Current scaling caps enforced by the governor based on pressure level.
/// These are dynamic limits that TuningManager should respect.
struct ScalingCaps {
    std::uint32_t ingestWorkers{0}; // 0 = use TuneAdvisor default
    std::uint32_t searchConcurrency{0};
    std::uint32_t listConcurrency{0};
    std::uint32_t grepConcurrency{0};
    std::uint32_t extractionConcurrency{0};
    std::uint32_t kgConcurrency{0};
    std::uint32_t enrichConcurrency{0}; // PBI-081 Phase 3: unified cap for symbol+entity+title
    std::uint32_t embedConcurrency{0};
    bool allowModelLoads{true};
    bool allowNewIngest{true};
};

// ============================================================================
// Resource Governor
// ============================================================================

/// Singleton resource governor that monitors cumulative resource usage
/// and coordinates scaling decisions across all daemon subsystems.
class ResourceGovernor {
public:
    /// Singleton accessor (daemon-scoped)
    static ResourceGovernor& instance() noexcept;

    // Non-copyable, non-movable
    ResourceGovernor(const ResourceGovernor&) = delete;
    ResourceGovernor& operator=(const ResourceGovernor&) = delete;
    ResourceGovernor(ResourceGovernor&&) = delete;
    ResourceGovernor& operator=(ResourceGovernor&&) = delete;

    // ========================================================================
    // Tick Interface (called by TuningManager)
    // ========================================================================

    /// Collect metrics from all dimensions and compute pressure level.
    /// Called every tick (~250ms) by TuningManager.
    /// @param sm ServiceManager for accessing subsystem metrics
    /// @return Current resource snapshot
    ResourceSnapshot tick(ServiceManager* sm);

    // ========================================================================
    // Admission Control (called BEFORE scaling decisions)
    // ========================================================================

    /// Check if scaling up a dimension is allowed under current pressure.
    /// @param dimension Name of the scaling dimension (for logging)
    /// @param delta Amount of scale-up requested
    /// @return true if scale-up is allowed
    [[nodiscard]] bool canScaleUp(std::string_view dimension, std::uint32_t delta = 1) const;

    /// Check if loading a model of given size is allowed.
    /// @param modelSizeBytes Estimated memory for the model
    /// @return true if load is allowed
    [[nodiscard]] bool canLoadModel(std::uint64_t modelSizeBytes) const;

    /// Check if new work (ingest items, requests) should be admitted.
    /// @return true if new work is allowed
    [[nodiscard]] bool canAdmitWork() const;

    /// Record DB lock contention signal from the latest tuning window.
    /// @param dbLockErrors Number of DB lock errors observed
    /// @param lockThreshold Threshold above which contention is considered active
    void reportDbLockContention(std::uint64_t dbLockErrors, std::uint32_t lockThreshold) noexcept;

    /// Apply DB contention-aware cap to KG concurrency target.
    [[nodiscard]] std::uint32_t
    capKgConcurrencyForDbContention(std::uint32_t requested) const noexcept;

    /// Apply DB contention-aware cap to embedding concurrency target.
    [[nodiscard]] std::uint32_t
    capEmbedConcurrencyForDbContention(std::uint32_t requested) const noexcept;

    /// Clamp document count for already-admitted embedding work (not a byte budget).
    /// Zero requests stay zero; positive requests retain progress even at Emergency.
    /// Does not grant admission: callers must retain their existing admission/defer gates.
    [[nodiscard]] std::size_t capEmbedJobDocuments(std::size_t requested) const noexcept;

    /// Recommend next connection slot target with hysteresis and governor gating.
    [[nodiscard]] std::uint32_t
    recommendConnectionSlotTarget(std::uint32_t currentSlots, std::uint32_t activeConnections,
                                  std::uint32_t minSlots, std::uint32_t maxSlots,
                                  std::uint32_t scaleStep,
                                  std::uint32_t hysteresisTicks = 3) noexcept;

    /// Compute a unified retry-after hint from queue/backpressure signals.
    [[nodiscard]] std::uint32_t
    recommendRetryAfterMs(std::uint64_t workerQueued, std::uint64_t maxWorkerQueue,
                          std::int64_t muxQueuedBytes, std::uint64_t maxMuxBytes,
                          std::uint64_t activeConnections, std::uint64_t maxActiveConn,
                          std::uint64_t postIngestQueued, std::uint64_t postIngestCapacity,
                          std::uint32_t controlIntervalMs) const noexcept;

    /// Compute backpressure read-pause delay under current governor pressure state.
    [[nodiscard]] std::uint32_t
    recommendBackpressureReadPauseMs(std::uint32_t baseMs) const noexcept;

    /// Recommend the maximum corpus-text byte budget for the in-memory simeon
    /// lexical enhancement build. Scales with the daemon memory budget and the
    /// current pressure level so the lexical build never starves the rest of
    /// the daemon under load. Callers can clamp further; this is the upper
    /// bound the governor is willing to grant. Returns 0 when the governor has
    /// no memory budget (caller should fall back to a conservative literal).
    [[nodiscard]] std::uint64_t recommendLexicalCorpusBytes() const noexcept;

    /// Recommend the maximum live heap for the in-memory simeon lexical index
    /// (BM25 postings, summed over every index one build holds), as counted by
    /// simeon::Bm25Index::memory_bytes(). This bounds the index itself; the
    /// corpus-text cap above does not: a SubwordAwareBackoff index runs ~8x its
    /// input text. The build polls this during the build, so a pressure rise
    /// stops it. Peak RSS while building runs up to ~2x the grant (arrays
    /// double as they grow).
    [[nodiscard]] std::uint64_t recommendLexicalIndexBytes() const noexcept;

    /// Per-document grant for content extraction plugins, served to them
    /// through the plugin host's resource_service.
    struct ExtractionBudget {
        std::uint32_t maxThreads{1};
        std::uint64_t maxDecompressedBytes{0};
    };

    /// Threads and decompressed bytes one document's extraction may use. Splits
    /// the cores and a 12.5% share of the memory budget across the current
    /// extraction worker cap, so all concurrent extractions together stay
    /// within that share. Each document gets at least 8 MiB, which lifts the
    /// total past the share only when workers * 8 MiB exceeds it. Shrinks
    /// under pressure; Critical and above get one thread.
    [[nodiscard]] ExtractionBudget recommendExtractionBudget() const noexcept;

    /// Recommend the maximum working-set byte budget for the SPQ vector index
    /// rebuild (training set + per-row encoded codes scratch). Scales with the
    /// daemon memory budget and current pressure so the rebuild does not push
    /// a small machine over its limit during a backfill of a large corpus.
    /// Callers should derive simeon_pq_train_limit and per-batch row counts
    /// from this cap when it is tighter than their static defaults.
    [[nodiscard]] std::uint64_t recommendVectorRebuildBudgetBytes() const noexcept;

    // ========================================================================
    // Pressure Response Actions (called based on level transitions)
    // ========================================================================

    /// Called when entering Warning level - cap scaling, reduce concurrency
    void onWarningLevel(ServiceManager* sm);

    /// Called when entering Critical level - evict models, shrink pools
    void onCriticalLevel(ServiceManager* sm);

    /// Called when entering Emergency level - halt new work, aggressive eviction
    void onEmergencyLevel(ServiceManager* sm);

    /// Called when returning to Normal level - restore full scaling
    void onNormalLevel(ServiceManager* sm);

    // ========================================================================
    // Scaling Caps (queried by TuningManager for gating)
    // ========================================================================

    /// Get maximum allowed ingest workers under current pressure
    [[nodiscard]] std::uint32_t maxIngestWorkers() const;

    /// Get maximum allowed search concurrency under current pressure
    [[nodiscard]] std::uint32_t maxSearchConcurrency() const;

    /// Get maximum allowed list concurrency under current pressure
    [[nodiscard]] std::uint32_t maxListConcurrency() const;

    /// Get maximum allowed grep concurrency under current pressure
    [[nodiscard]] std::uint32_t maxGrepConcurrency() const;

    /// Get maximum allowed enrichment concurrency under current pressure.
    /// PBI-081 Phase 3: single governor cap for the collapsed symbol+entity+title stages.
    [[nodiscard]] std::uint32_t maxEnrichConcurrency() const;

    /// Get maximum allowed embed concurrency under current pressure
    [[nodiscard]] std::uint32_t maxEmbedConcurrency() const;

    /// Get maximum allowed extraction concurrency under current pressure
    [[nodiscard]] std::uint32_t maxExtractionConcurrency() const;

    /// Get maximum allowed KG concurrency under current pressure
    [[nodiscard]] std::uint32_t maxKgConcurrency() const;

    // ========================================================================
    // Observability
    // ========================================================================

    /// Get the most recent snapshot (thread-safe copy)
    [[nodiscard]] ResourceSnapshot getSnapshot() const;

    /// Get current pressure level (fast, atomic read)
    [[nodiscard]] ResourcePressureLevel getPressureLevel() const noexcept;

    /// Whether the host (not just this daemon) is currently busy (fast, atomic read).
    [[nodiscard]] bool hostPressureElevated() const noexcept {
        return hostPressureElevated_.load(std::memory_order_acquire);
    }

    /// Admission for deferrable background work. Returns false while the host is busy, until
    /// the work has waited tuning.resource.background_max_deferral_s; then one pass is let
    /// through and the wait starts over. Must-run work (recovery, integrity checks, WAL
    /// checkpoints) never calls this.
    [[nodiscard]] bool admitDeferrable(DeferrableWork kind);

    /// Deferrable work currently held back for host pressure, in enum order.
    [[nodiscard]] std::vector<DeferrableWork> deferredWork() const;

    /// Get current scaling caps (thread-safe copy)
    [[nodiscard]] ScalingCaps getScalingCaps() const;

    /// Recompute caps for the current pressure level after a typed tuning reload.
    void refreshScalingCaps();

#ifdef YAMS_TESTING
    /// Test-only: expose updateScalingCaps for unit tests.
    void testing_updateScalingCaps(ResourcePressureLevel level) { updateScalingCaps(level); }
    /// Test-only: expose computeLevel for unit tests.
    ResourcePressureLevel testing_computeLevel(const ResourceSnapshot& snap) {
        return computeLevel(snap);
    }
    /// Test-only: replace the host pressure sampler (nullptr restores the platform sampler)
    /// and force the next tick to resample.
    void testing_setHostPressureSampler(std::function<HostPressureSample()> sampler) {
        std::unique_lock lock(mutex_);
        hostSampler_ = std::move(sampler);
        lastHostSampleTime_ = {};
    }
    /// Test-only: forget all deferral state.
    void testing_resetDeferralGates() {
        std::lock_guard lock(deferralMutex_);
        deferralGates_ = {};
        deferredWorkMask_.store(0, std::memory_order_release);
    }
    /// Test-only: end the startup grace period, so Critical and Emergency are reported.
    /// Returns the previous startup time for testing_restoreStartupTime().
    /// Call only while no tick thread is running.
    std::chrono::steady_clock::time_point testing_endStartupGrace() noexcept {
        const auto previous = startupTime_;
        startupTime_ =
            std::chrono::steady_clock::now() - kStartupGracePeriod - std::chrono::seconds(1);
        return previous;
    }
    /// Test-only: restore a startup time saved by testing_endStartupGrace().
    void testing_restoreStartupTime(std::chrono::steady_clock::time_point t) noexcept {
        startupTime_ = t;
    }
    /// Test-only: set pressure state for hysteresis tests.
    void testing_setPressureState(ResourcePressureLevel level,
                                  std::chrono::steady_clock::time_point when) {
        std::unique_lock lock(mutex_);
        currentLevel_.store(level, std::memory_order_relaxed);
        proposedLevel_ = level;
        proposedLevelSince_ = when;
    }
#endif

    // ========================================================================
    // Dynamic Pool Registry (formerly PoolManager)
    // ========================================================================

    struct PoolConfig {
        std::uint32_t min_size{1};
        std::uint32_t max_size{32};
        std::uint32_t cooldown_ms{500};
        std::uint32_t low_watermark{25};
        std::uint32_t high_watermark{85};
    };

    struct PoolDelta {
        std::string component;
        int change{0};
        std::string reason;
        std::uint32_t cooldown_ms{0};
    };

    struct PoolStats {
        std::uint32_t current_size{0};
        std::uint64_t resize_events{0};
        std::uint64_t rejected_on_cap{0};
        std::uint64_t throttled_on_cooldown{0};
    };

    void configurePool(const std::string& component, const PoolConfig& cfg);
    [[nodiscard]] std::uint32_t applyPoolDelta(const PoolDelta& delta);
    [[nodiscard]] PoolStats poolStats(const std::string& component) const;
    [[nodiscard]] std::size_t shrinkAllPools();

private:
    ResourceGovernor();
    ~ResourceGovernor() = default;

    /// Collect metrics from ServiceManager into snapshot
    void collectMetrics(ServiceManager* sm, ResourceSnapshot& snap);

    /// Compute pressure level from snapshot with hysteresis
    ResourcePressureLevel computeLevel(const ResourceSnapshot& snap);

    /// Sample host pressure (rate limited) and update the elevated flag.
    void collectHostPressure(ResourceSnapshot& snap);

    /// Update CPU-based admission control with hysteresis
    void updateCpuAdmissionControl(const ResourceSnapshot& snap);

    /// Scale a byte budget down for the current pressure level, never below `floor`.
    /// Shared by the recommend*Bytes() budgets.
    [[nodiscard]] std::uint64_t scaleBudgetForPressure(std::uint64_t cap,
                                                       std::uint64_t floor) const noexcept;

    /// Update scaling caps based on pressure level.
    void updateScalingCaps(ResourcePressureLevel level);

    /// Update scaling caps while mutex_ is held exclusively.
    void updateScalingCapsLocked(ResourcePressureLevel level);

    /// Check if eviction cooldown has elapsed
    bool canEvict() const;

    /// Record eviction timestamp for cooldown
    void recordEviction();

    struct PoolEntry {
        PoolConfig cfg{};
        std::uint32_t size{0};
        std::uint64_t last_resize_ns{0};
        PoolStats stats{};
    };

    // Thread safety
    mutable std::shared_mutex mutex_;

    // State
    ResourceSnapshot lastSnapshot_{};
    ScalingCaps scalingCaps_{};
    std::atomic<ResourcePressureLevel> currentLevel_{ResourcePressureLevel::Normal};

    // Hysteresis tracking (time-based, decoupled from tick interval)
    std::chrono::steady_clock::time_point proposedLevelSince_{};
    ResourcePressureLevel proposedLevel_{ResourcePressureLevel::Normal};

    // Eviction cooldown
    std::chrono::steady_clock::time_point lastEvictionTime_{};

    // CPU utilization sampling state: deltas for calculating process CPU usage
    mutable std::uint64_t lastProcJiffies_{0};
    mutable std::uint64_t lastTotalJiffies_{0};

    // Cached /proc read state to throttle filesystem I/O
    std::chrono::steady_clock::time_point lastProcReadTime_{};
    std::uint64_t cachedRssBytes_{0};
    std::uint64_t cachedAnonBytes_{0};
    double cachedCpuPercent_{0.0};

    // Host pressure sampling state. PSI avg10 only moves every 2s, so sample at most once a
    // second and reuse the cached reading on the ticks in between.
    std::function<HostPressureSample()> hostSampler_;
    std::chrono::steady_clock::time_point lastHostSampleTime_{};
    HostPressureSample cachedHostSample_{};
    std::atomic<bool> hostPressureElevated_{false};
    static constexpr auto kMinHostSampleInterval = std::chrono::seconds(1);

    // Deferral state per DeferrableWork kind.
    mutable std::mutex deferralMutex_;
    std::array<DeferralGate, kDeferrableWorkKinds> deferralGates_{};
    std::atomic<std::uint8_t> deferredWorkMask_{0};

    // CPU admission control state (time-based hysteresis)
    std::atomic<bool> cpuAdmissionBlocked_{false};
    std::chrono::steady_clock::time_point cpuHighSince_{};
    std::chrono::steady_clock::time_point cpuLowSince_{};

    // DB lock contention and connection slot tuning state
    std::atomic<std::uint8_t> dbLockContentionLevel_{0}; // 0=none, 1=moderate, 2=severe
    std::atomic<std::uint32_t> connSlotHighTicks_{0};
    std::atomic<std::uint32_t> connSlotLowTicks_{0};

    // Dynamic pool registry
    std::vector<std::pair<std::string, PoolEntry>> pools_;

    // Startup grace period: prevent false Emergency during early init
    std::chrono::steady_clock::time_point startupTime_{std::chrono::steady_clock::now()};
    static constexpr auto kStartupGracePeriod = std::chrono::seconds(10);
    [[nodiscard]] bool startupGraceActive() const noexcept {
        return (std::chrono::steady_clock::now() - startupTime_) < kStartupGracePeriod;
    }
};

} // namespace yams::daemon
