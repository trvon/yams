// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

// pi-lens-ignore: fatal error
#include <yams/core/types.h>
#include <yams/daemon/p2p/ring_policy.h>

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <nlohmann/json.hpp>

namespace yams::daemon::p2p {

/// Generate a deterministic, hash-based portable `seriesId` ("series:<64-hex>") from
/// `(originNodeId, logicalDocId)` that never embeds device-local filesystem paths.
[[nodiscard]] Result<std::string> makePortableSeriesId(std::string_view originNodeId,
                                                       std::string_view logicalDocId);

/// Returns true if `key` names a device-local path or host attribute that must be
/// stripped before syncing portable metadata across peers.
[[nodiscard]] bool isDeviceLocalPathKey(std::string_view key) noexcept;

/// Returns true if `value` starts with a device-local filesystem prefix
/// (macOS `/Users/`, Linux `/home/`, Windows `C:\` / `[A-Za-z]:\`, iOS `/var/mobile/`,
/// Android `/data/user/`, or `file://` URLs targeting those prefixes).
[[nodiscard]] bool hasDeviceLocalPathPrefix(std::string_view value) noexcept;

/// Return a copy of `meta` with all device-local path keys and device-local path values
/// removed while preserving portable fields (`seriesId`, `parents`, `title`, `mime`,
/// tags, content hashes, etc.).
[[nodiscard]] std::map<std::string, std::string>
sanitizePortableMetadata(const std::map<std::string, std::string>& meta);

/// JSON overload of `sanitizePortableMetadata`, recursively stripping device-local path
/// keys and values from objects and arrays while preserving portable metadata.
[[nodiscard]] nlohmann::json sanitizePortableMetadata(const nlohmann::json& meta);

struct SeriesHead {
    std::string headId;
    std::string seriesId;
    std::vector<std::string> parents;
    std::uint64_t lamport{0};
    std::string writerId;
    std::string contentHash;

    [[nodiscard]] bool operator==(const SeriesHead&) const noexcept = default;
};

struct SeriesForkResolution {
    bool isForked{false};
    std::vector<SeriesHead> activeHeads;
    std::optional<SeriesHead> selectedHead;
};

/// Resolve the active head set for a document series according to `policy.conflictPolicy`:
/// - `ConflictPolicy::KeepForks`: preserves all concurrent un-superseded tips
///   (`isForked == true` when `activeHeads.size() >= 2`). A merge head listing all prior
///   fork tips in `parents` resolves `isForked` back to `false`.
/// - `ConflictPolicy::LastWriteWins`: selects a single deterministic winner among tips
///   using `(lamport, writerId, contentHash)` tie-breaking (`isForked == false`).
[[nodiscard]] SeriesForkResolution resolveSeriesHeads(const RingPolicy& policy,
                                                      const std::vector<SeriesHead>& heads);

} // namespace yams::daemon::p2p
