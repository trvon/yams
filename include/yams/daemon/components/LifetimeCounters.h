// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#pragma once

#include <yams/core/types.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <mutex>

namespace yams::daemon {

enum class LifetimeCounter : std::uint8_t {
    Requests,
    Searches,
    PostIngestProcessed,
    PostIngestFailed,
    RepairBatches,
    RepairEmbeddings,
    DedupSavedBytes,
    Count_,
};

inline constexpr std::size_t kLifetimeCounterCount =
    static_cast<std::size_t>(LifetimeCounter::Count_);

using LifetimeTotals = std::array<std::uint64_t, kLifetimeCounterCount>;

/// Totals that outlive the daemon process.
///
/// The daemon's own counters start at zero with every process, and some restart sooner: the
/// search counters belong to the search engine, which is replaced on rebuild. observe() takes
/// the current value of such a counter and adds only its growth, reading a drop as a restart.
/// The totals are kept in a small JSON file, replaced atomically.
///
/// Thread-safe.
class LifetimeCounters {
public:
    /// Adds the totals saved at `path` to those observed so far, and saves there from now on.
    /// A missing file is a first run. A file that cannot be parsed is set aside as
    /// `<path>.corrupt`; an unreadable one fails the open, so it is never overwritten.
    Result<void> open(const std::filesystem::path& path);
    [[nodiscard]] bool isOpen() const;

    void observe(LifetimeCounter counter, std::uint64_t current);
    struct LifetimeReadout {
        LifetimeTotals sinceStart{};
        LifetimeTotals totals{};
        bool isOpen{false};
    };
    /// Observe all counters whose bit `(1U << i)` is set in `presentMask` under a single lock,
    /// returning the resulting monotonic `sinceStart` and `totals` snapshots.
    [[nodiscard]] LifetimeReadout observeBatch(const LifetimeTotals& currents,
                                               std::uint8_t presentMask);
    [[nodiscard]] LifetimeTotals totals() const;
    /// Growth observed by this process: the totals without what open() loaded.
    [[nodiscard]] LifetimeTotals sinceStart() const;

    /// Writes the totals when they changed since the last save. No-op before open().
    Result<void> save();

private:
    mutable std::mutex mutex_;
    std::mutex saveMutex_; // one writer of the temporary file at a time; taken before mutex_
    std::filesystem::path path_;
    LifetimeTotals totals_{};
    LifetimeTotals sinceStart_{};
    LifetimeTotals lastSeen_{};
    LifetimeTotals saved_{};
};

} // namespace yams::daemon
