// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

#include <cstdint>
#include <optional>
#include <string_view>

namespace yams::daemon::p2p {

enum class RingKind : std::uint8_t {
    Personal = 0,
    Shared = 1,
    Collaborative = 2,
};

enum class ConflictPolicy : std::uint8_t {
    LastWriteWins = 0,
    KeepForks = 1,
};

enum class TombstonePolicy : std::uint8_t {
    Propagate = 0,
    LocalOnly = 1,
};

struct RingPolicy {
    RingKind kind{RingKind::Personal};
    ConflictPolicy conflictPolicy{ConflictPolicy::LastWriteWins};
    TombstonePolicy tombstonePolicy{TombstonePolicy::Propagate};
    bool ownerOnlyWriters{false};
    bool allowReaderPeers{false};

    [[nodiscard]] static RingPolicy forKind(RingKind kind) noexcept;

    [[nodiscard]] bool operator==(const RingPolicy&) const noexcept = default;
};

[[nodiscard]] std::string_view ringKindToString(RingKind kind) noexcept;
[[nodiscard]] std::optional<RingKind> parseRingKind(std::string_view value) noexcept;
[[nodiscard]] std::string_view conflictPolicyToString(ConflictPolicy policy) noexcept;
[[nodiscard]] std::string_view tombstonePolicyToString(TombstonePolicy policy) noexcept;

[[nodiscard]] bool shouldPropagateTombstone(const RingPolicy& policy) noexcept;
[[nodiscard]] bool canWriterPublish(const RingPolicy& policy, bool isOwner, bool isReader) noexcept;

} // namespace yams::daemon::p2p
