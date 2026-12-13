// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <yams/core/types.h>
#include <yams/memory_sync/sync_trust.h>

namespace yams::memory_sync {

/// Canonical `yams://` pairing URI payload shared across CLI, mobile, and daemon.
///
/// Canonical query keys:
/// - `ring`  (legacy alias accepted on parse: `corpus`)
/// - `epoch` (positive uint64, default 1)
/// - `node`  (inviter/peer node ID)
/// - `pin`   (optional TLS/identity fingerprint pin)
/// - `wk`    (optional writer public key)
/// - `tok`   (optional invite token; legacy alias accepted on parse: `token`)
/// - `role`  (`writer` or `reader`; defaults to `writer` when omitted on parse)
/// - `mbox`  (optional mailbox URL; legacy alias accepted on parse: `mailbox`)
struct PairingUri {
    std::string host;
    std::uint16_t port = 0;
    std::string ring;
    std::uint64_t epoch = 1;
    std::string nodeId;
    std::string pin;
    std::string writerPubKey;
    std::string token;
    SyncRole role = SyncRole::Writer;
    std::string mailboxUrl;
};

/// Format a validated `PairingUri` as a canonical `yams://host:port?ring=...` URI.
[[nodiscard]] Result<std::string> formatPairingUri(const PairingUri& uri);

/// Parse and validate a `yams://` pairing URI (supports IPv4, hostname, and bracketed IPv6).
/// Accepts canonical keys (`ring`, `tok`, `mbox`) and legacy aliases (`corpus`, `token`,
/// `mailbox`), rejecting duplicate/conflicting keys, invalid ring IDs, and invalid roles.
[[nodiscard]] Result<PairingUri> parsePairingUri(std::string_view raw);

} // namespace yams::memory_sync
