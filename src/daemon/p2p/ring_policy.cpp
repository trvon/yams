// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/daemon/p2p/ring_policy.h>

namespace yams::daemon::p2p {

RingPolicy RingPolicy::forKind(RingKind kind) noexcept {
    switch (kind) {
        case RingKind::Personal:
            return RingPolicy{
                .kind = RingKind::Personal,
                .conflictPolicy = ConflictPolicy::LastWriteWins,
                .tombstonePolicy = TombstonePolicy::Propagate,
                .ownerOnlyWriters = false,
                .allowReaderPeers = false,
            };
        case RingKind::Shared:
            return RingPolicy{
                .kind = RingKind::Shared,
                .conflictPolicy = ConflictPolicy::LastWriteWins,
                .tombstonePolicy = TombstonePolicy::LocalOnly,
                .ownerOnlyWriters = true,
                .allowReaderPeers = true,
            };
        case RingKind::Collaborative:
            return RingPolicy{
                .kind = RingKind::Collaborative,
                .conflictPolicy = ConflictPolicy::KeepForks,
                .tombstonePolicy = TombstonePolicy::LocalOnly,
                .ownerOnlyWriters = false,
                .allowReaderPeers = true,
            };
    }
    return RingPolicy{
        .kind = RingKind::Personal,
        .conflictPolicy = ConflictPolicy::LastWriteWins,
        .tombstonePolicy = TombstonePolicy::Propagate,
        .ownerOnlyWriters = false,
        .allowReaderPeers = false,
    };
}

std::string_view ringKindToString(RingKind kind) noexcept {
    switch (kind) {
        case RingKind::Personal:
            return "personal";
        case RingKind::Shared:
            return "shared";
        case RingKind::Collaborative:
            return "collaborative";
    }
    return "personal";
}

std::optional<RingKind> parseRingKind(std::string_view value) noexcept {
    if (value == "personal") {
        return RingKind::Personal;
    }
    if (value == "shared") {
        return RingKind::Shared;
    }
    if (value == "collaborative") {
        return RingKind::Collaborative;
    }
    return std::nullopt;
}

std::string_view conflictPolicyToString(ConflictPolicy policy) noexcept {
    switch (policy) {
        case ConflictPolicy::LastWriteWins:
            return "last_write_wins";
        case ConflictPolicy::KeepForks:
            return "keep_forks";
    }
    return "last_write_wins";
}

std::string_view tombstonePolicyToString(TombstonePolicy policy) noexcept {
    switch (policy) {
        case TombstonePolicy::Propagate:
            return "propagate";
        case TombstonePolicy::LocalOnly:
            return "local_only";
    }
    return "propagate";
}

bool shouldPropagateTombstone(const RingPolicy& policy) noexcept {
    return policy.tombstonePolicy == TombstonePolicy::Propagate;
}

bool canWriterPublish(const RingPolicy& policy, bool isOwner, bool isReader) noexcept {
    if (isReader) {
        return false;
    }
    if (policy.ownerOnlyWriters) {
        return isOwner;
    }
    return true;
}

} // namespace yams::daemon::p2p
