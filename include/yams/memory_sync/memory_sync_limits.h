// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

#include <cstddef>

namespace yams::memory_sync {

/// Typed reconciliation/resource limits. These bound work retained or requested by
/// one loop; callers tune them through MemorySyncConfig rather than environment knobs.
struct MemorySyncLimits {
    std::size_t maxIndexObjectsPerSync{512};
    std::size_t maxEnvelopeBytes{std::size_t{64} * 1024};
    std::size_t maxValueBytes{std::size_t{16} * 1024 * 1024};
    std::size_t maxMergedKeys{4096};
    std::size_t maxCacheBytes{std::size_t{64} * 1024 * 1024};
    std::size_t maxTrackedIdentities{8192};
    /// Envelopes whose signature this loop has already checked. The set holds the
    /// envelope digest, so an entry is roughly 150 bytes at capacity.
    std::size_t maxVerifiedEnvelopes{65536};
    /// Maximum legacy index objects inspected while building missing counter entries.
    std::size_t maxHistoryMigrationObjects{8192};
    /// Maximum legacy envelope bytes retained while rebuilding one writer's counter index.
    std::size_t maxHistoryMigrationBytes{std::size_t{64} * 1024 * 1024};
    /// Aggregate encoded envelope + index-key bytes observed across a complete sweep,
    /// charged before retaining causal identities (even for misplaced envelopes).
    /// Together with maxTrackedIdentities (also the candidate-count ceiling), bounds
    /// decoded scan state in proportion to input. Not an allocator/RSS ceiling.
    std::size_t maxScanBytes{std::size_t{64} * 1024 * 1024};
    /// A disk-backed sweep that exhausts maxScanBytes retries with a 4x larger budget, up to
    /// this ceiling and the free space in its scratch directory, so a store that grows past the
    /// starting budget still completes. The in-memory sweep keeps maxScanBytes fixed.
    std::size_t maxScanBytesCeiling{std::size_t{8} * 1024 * 1024 * 1024};
};

} // namespace yams::memory_sync
