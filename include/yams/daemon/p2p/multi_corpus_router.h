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

struct InboundSyncEnvelope {
    std::string corpusId;
    std::string senderNodeId;
    SyncFrameKind kind{SyncFrameKind::Write};
    bool senderIsOwner{false};
    bool senderIsReader{false};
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

    /// Route an inbound sync envelope by `corpusId`, enforcing role write gating and
    /// per-ring tombstone propagation policy before dispatching to the registered handler.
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
    };

    mutable std::shared_mutex mutex_;
    std::map<std::string, CorpusEntry, std::less<>> entries_;
};

} // namespace yams::daemon::p2p
