// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <yams/core/types.h>
#include <yams/memory_sync/memory_sync.h>
#include <yams/memory_sync/version_vector.h>
#include <yams/storage/storage_backend.h>

namespace yams::memory_sync {

enum class IngressSource : std::uint8_t { Local, DirectPeer, Mailbox };

struct MailboxBridgeConfig {
    std::size_t maxDeltasPerPush{128};
    std::size_t maxDeltasPerPull{512};
    std::size_t maxPullBytes{std::size_t{32} * 1024 * 1024};
    std::size_t maxIndexKeysPerPage{512};
    std::size_t maxEnvelopeBytes{std::size_t{64} * 1024};
    std::size_t maxValueBytes{std::size_t{16} * 1024 * 1024};
    std::size_t maxHeadBytes{128};
    std::size_t headFastPathMaxConsecutive{16};
    std::string headKey{"head"};
};

struct MailboxPullStats {
    bool headFastPathHit{false};
    std::size_t indexKeysScanned{0};
    std::size_t deltasFetched{0};
    std::size_t deltasApplied{0};
    std::size_t deltasReplayed{0};
    std::size_t deltasQuarantined{0};
};

struct MailboxPushStats {
    std::size_t deltasInspected{0};
    std::size_t deltasUploaded{0};
    std::size_t blobsUploaded{0};
    std::size_t suppressedByVv{0};
    std::size_t suppressedByHash{0};
    std::size_t suppressedByIngress{0};
    bool headUpdated{false};
};

struct MailboxSyncStats {
    MailboxPullStats pull;
    MailboxPushStats push;
};

/// Bridges a local authoritative `MemorySyncLoop` (keeping `exclusiveBackend = true`)
/// with a shared remote mailbox `IStorageBackend` (such as a sealed HTTP/S3 mailbox).
///
/// Guarantees:
/// - **3-guard echo suppression:** tracks `mailboxKnownVv_`, `mailboxKnownHashes_`,
///   and per-record `ingressSource_` so deltas pulled from the mailbox become locally
///   durable (and eligible for direct LAN export) with zero re-uploads back to the
///   mailbox.
/// - **128-byte `head` fast-path:** `pullFromMailbox()` first checks a compact `head`
///   object against `lastSeenHead_`; if unchanged, it returns immediately with zero
///   `listPage("index/")` calls.
class MailboxBridge {
public:
    MailboxBridge(MemorySyncLoop& localLoop, std::shared_ptr<storage::IStorageBackend> mailbox,
                  MailboxBridgeConfig config = {});

    /// Pull new deltas from the remote mailbox and apply them into `localLoop_`.
    Result<MailboxPullStats> pullFromMailbox();

    /// Export unseen local and third-party deltas from `localLoop_` and upload them
    /// to the remote mailbox, updating the compact `head` object when new deltas land.
    Result<MailboxPushStats> pushToMailbox();

    /// Run one full pull-then-push reconciliation cycle against the mailbox.
    Result<MailboxSyncStats> syncOnce();

    [[nodiscard]] const VersionVector& mailboxKnownVersion() const noexcept {
        return mailboxKnownVv_;
    }

    [[nodiscard]] std::size_t mailboxKnownHashCount() const noexcept {
        return mailboxKnownHashes_.size();
    }

    [[nodiscard]] const std::optional<std::vector<std::byte>>& lastSeenHead() const noexcept {
        return lastSeenHead_;
    }

    [[nodiscard]] std::optional<IngressSource> ingressSourceOf(std::string_view recordHash) const;

private:
    [[nodiscard]] std::vector<std::byte> computeHeadPayload() const;

    MemorySyncLoop& localLoop_;
    std::shared_ptr<storage::IStorageBackend> mailbox_;
    MailboxBridgeConfig config_;

    // 3-guard echo suppression state:
    VersionVector mailboxKnownVv_;
    std::set<std::string> mailboxKnownHashes_;
    std::unordered_map<std::string, IngressSource> ingressSource_;

    // 128-byte head fast-path state:
    std::optional<std::vector<std::byte>> lastSeenHead_;
    std::size_t consecutiveFastPathHits_{0};
    bool headDirty_{false};
};

} // namespace yams::memory_sync
