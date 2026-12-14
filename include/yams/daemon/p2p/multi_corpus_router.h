// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

// pi-lens-ignore: fatal error
#include <yams/core/types.h>
#include <yams/daemon/p2p/ring_policy.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>

namespace yams::daemon::p2p {

enum class SyncFrameKind : std::uint8_t {
    Write = 0,
    Tombstone = 1,
    ReadSync = 2,
};

/// Authenticated role of a peer within a specific corpus, derived from local membership
/// or trust state rather than from fields in the inbound network envelope.
enum class PeerCorpusRole : std::uint8_t {
    Owner = 0,
    Writer = 1,
    Reader = 2,
};

struct InboundSyncEnvelope {
    std::string corpusId;
    std::string senderNodeId;
    SyncFrameKind kind{SyncFrameKind::Write};
    std::string payload;
};

enum class RouteDisposition : std::uint8_t {
    Dispatched = 0,
    DroppedLocalTombstone = 1,
};

struct RouteOutcome {
    RouteDisposition disposition{RouteDisposition::Dispatched};
};

enum class OutboundTombstoneDecision : std::uint8_t {
    Propagate = 0,
    SuppressLocalOnly = 1,
};

/// Thread-safe multi-corpus hub router that multiplexes inbound sync frames across
/// registered corpora on a single listener while enforcing per-ring role and tombstone policies.
class MultiCorpusRouter {
public:
    using CorpusHandler = std::function<Result<void>(const InboundSyncEnvelope&)>;
    /// Optional external resolver returning the authenticated role for `(corpusId, senderNodeId)`
    /// (e.g. backed by RuntimeTrustStore or session-authenticated peer membership).
    /// Invoked outside the router lock when no per-corpus explicit role is registered.
    using RoleResolver = std::function<std::optional<PeerCorpusRole>(
        std::string_view corpusId, std::string_view senderNodeId)>;

    MultiCorpusRouter() = default;
    ~MultiCorpusRouter() = default;

    MultiCorpusRouter(const MultiCorpusRouter&) = delete;
    MultiCorpusRouter& operator=(const MultiCorpusRouter&) = delete;
    MultiCorpusRouter(MultiCorpusRouter&&) = delete;
    MultiCorpusRouter& operator=(MultiCorpusRouter&&) = delete;

    /// Register a corpus route with its ring policy and inbound frame handler.
    Result<void> registerCorpus(std::string corpusId, RingPolicy policy, CorpusHandler handler);

    /// Remove a previously registered corpus route.
    Result<void> unregisterCorpus(std::string_view corpusId);

    /// Authorize `nodeId` with `role` for `corpusId`. Explicit per-corpus roles take precedence
    /// over any configured fallback `RoleResolver`.
    Result<void> setPeerRole(std::string_view corpusId, std::string nodeId, PeerCorpusRole role);

    /// Revoke an explicit peer role for `corpusId`.
    Result<void> removePeerRole(std::string_view corpusId, std::string_view nodeId);

    /// Install or clear an optional fallback role resolver consulted when `senderNodeId` is not
    /// present in a corpus's explicit peer-role table.
    void setRoleResolver(RoleResolver resolver);

    /// Route an inbound sync envelope by `corpusId`, enforcing authenticated peer-role gating
    /// (`allowReaderPeers`, `ownerOnlyWriters`) and per-ring tombstone propagation policy before
    /// dispatching to the registered handler.
    /// Unknown corpora are rejected with a generic error that never leaks other corpora.
    Result<RouteOutcome> routeInbound(const InboundSyncEnvelope& envelope) const;

    /// Evaluate whether a local tombstone for `corpusId` should be propagated to peers.
    /// Shared and Collaborative rings suppress outbound tombstone propagation while
    /// permitting local deletes.
    Result<OutboundTombstoneDecision> evaluateOutboundTombstone(std::string_view corpusId) const;

    /// Returns true if a registered corpus permits local deletion (always true when registered,
    /// including when `TombstonePolicy::LocalOnly` suppresses peer propagation).
    [[nodiscard]] bool allowsLocalDelete(std::string_view corpusId) const;

    [[nodiscard]] bool hasCorpus(std::string_view corpusId) const;
    [[nodiscard]] std::optional<RingPolicy> policyFor(std::string_view corpusId) const;
    [[nodiscard]] std::size_t corpusCount() const noexcept;

private:
    struct CorpusEntry {
        RingPolicy policy;
        CorpusHandler handler;
        std::map<std::string, PeerCorpusRole, std::less<>> peerRoles;
    };

    mutable std::shared_mutex mutex_;
    std::map<std::string, CorpusEntry, std::less<>> entries_;
    RoleResolver roleResolver_;
};

} // namespace yams::daemon::p2p
