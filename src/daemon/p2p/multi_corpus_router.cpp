// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/daemon/p2p/multi_corpus_router.h>

#include <mutex>
#include <utility>

namespace yams::daemon::p2p {
namespace {

constexpr const char* kOpaqueCorpusError = "corpus not available";

} // namespace

Result<void> MultiCorpusRouter::registerCorpus(std::string corpusId, RingPolicy policy,
                                               CorpusHandler handler) {
    if (corpusId.empty()) {
        return Error{ErrorCode::InvalidArgument, "corpus id must not be empty"};
    }
    if (!handler) {
        return Error{ErrorCode::InvalidArgument, "corpus handler must not be empty"};
    }

    std::unique_lock lock(mutex_);
    auto [it, inserted] =
        entries_.emplace(std::move(corpusId), CorpusEntry{policy, std::move(handler), {}});
    if (!inserted) {
        return Error{ErrorCode::Conflict, "corpus already registered"};
    }
    return Result<void>{};
}

Result<void> MultiCorpusRouter::unregisterCorpus(std::string_view corpusId) {
    if (corpusId.empty()) {
        return Error{ErrorCode::InvalidArgument, "corpus id must not be empty"};
    }

    std::unique_lock lock(mutex_);
    auto it = entries_.find(corpusId);
    if (it == entries_.end()) {
        return Error{ErrorCode::NotFound, kOpaqueCorpusError};
    }
    entries_.erase(it);
    return Result<void>{};
}

Result<void> MultiCorpusRouter::setPeerRole(std::string_view corpusId, std::string nodeId,
                                            PeerCorpusRole role) {
    if (corpusId.empty() || nodeId.empty()) {
        return Error{ErrorCode::InvalidArgument, "corpus id and node id must not be empty"};
    }

    std::unique_lock lock(mutex_);
    auto it = entries_.find(corpusId);
    if (it == entries_.end()) {
        return Error{ErrorCode::NotFound, kOpaqueCorpusError};
    }
    it->second.peerRoles.insert_or_assign(std::move(nodeId), role);
    return Result<void>{};
}

Result<void> MultiCorpusRouter::removePeerRole(std::string_view corpusId, std::string_view nodeId) {
    if (corpusId.empty() || nodeId.empty()) {
        return Error{ErrorCode::InvalidArgument, "corpus id and node id must not be empty"};
    }

    std::unique_lock lock(mutex_);
    auto it = entries_.find(corpusId);
    if (it == entries_.end()) {
        return Error{ErrorCode::NotFound, kOpaqueCorpusError};
    }
    auto roleIt = it->second.peerRoles.find(nodeId);
    if (roleIt != it->second.peerRoles.end()) {
        it->second.peerRoles.erase(roleIt);
    }
    return Result<void>{};
}

void MultiCorpusRouter::setRoleResolver(RoleResolver resolver) {
    std::unique_lock lock(mutex_);
    roleResolver_ = std::move(resolver);
}

Result<RouteOutcome> MultiCorpusRouter::routeInbound(const InboundSyncEnvelope& envelope) const {
    if (envelope.senderNodeId.empty()) {
        return Error{ErrorCode::PermissionDenied, "sender node id is required"};
    }
    if (envelope.corpusId.empty()) {
        return Error{ErrorCode::NotFound, kOpaqueCorpusError};
    }

    RingPolicy policy{};
    CorpusHandler handler;
    std::optional<PeerCorpusRole> resolvedRole;
    RoleResolver fallbackResolver;
    {
        std::shared_lock lock(mutex_);
        auto it = entries_.find(envelope.corpusId);
        if (it == entries_.end()) {
            return Error{ErrorCode::NotFound, kOpaqueCorpusError};
        }
        policy = it->second.policy;
        handler = it->second.handler;
        auto roleIt = it->second.peerRoles.find(envelope.senderNodeId);
        if (roleIt != it->second.peerRoles.end()) {
            resolvedRole = roleIt->second;
        } else {
            fallbackResolver = roleResolver_;
        }
    }

    if (!resolvedRole.has_value() && fallbackResolver) {
        resolvedRole = fallbackResolver(envelope.corpusId, envelope.senderNodeId);
    }
    if (!resolvedRole.has_value()) {
        return Error{ErrorCode::PermissionDenied, "sender not authorized for corpus"};
    }

    const bool isOwner = (*resolvedRole == PeerCorpusRole::Owner);
    const bool isReader = (*resolvedRole == PeerCorpusRole::Reader);

    if (isReader && !policy.allowReaderPeers) {
        return Error{ErrorCode::PermissionDenied, "reader peers not permitted for corpus"};
    }

    switch (envelope.kind) {
        case SyncFrameKind::Write:
            if (!canWriterPublish(policy, isOwner, isReader)) {
                return Error{ErrorCode::PermissionDenied, "sender role not permitted to write"};
            }
            break;
        case SyncFrameKind::Tombstone:
            if (!canWriterPublish(policy, isOwner, isReader)) {
                return Error{ErrorCode::PermissionDenied, "sender role not permitted to write"};
            }
            if (!shouldPropagateTombstone(policy)) {
                return RouteOutcome{RouteDisposition::DroppedLocalTombstone};
            }
            break;
        case SyncFrameKind::ReadSync:
            break;
        default:
            return Error{ErrorCode::InvalidArgument, "unknown sync frame kind"};
    }

    auto dispatchResult = handler(envelope);
    if (!dispatchResult) {
        return dispatchResult.error();
    }
    return RouteOutcome{RouteDisposition::Dispatched};
}

Result<OutboundTombstoneDecision>
MultiCorpusRouter::evaluateOutboundTombstone(std::string_view corpusId) const {
    if (corpusId.empty()) {
        return Error{ErrorCode::NotFound, kOpaqueCorpusError};
    }

    std::shared_lock lock(mutex_);
    auto it = entries_.find(corpusId);
    if (it == entries_.end()) {
        return Error{ErrorCode::NotFound, kOpaqueCorpusError};
    }
    if (shouldPropagateTombstone(it->second.policy)) {
        return OutboundTombstoneDecision::Propagate;
    }
    return OutboundTombstoneDecision::SuppressLocalOnly;
}

bool MultiCorpusRouter::allowsLocalDelete(std::string_view corpusId) const {
    return hasCorpus(corpusId);
}

bool MultiCorpusRouter::hasCorpus(std::string_view corpusId) const {
    if (corpusId.empty()) {
        return false;
    }
    std::shared_lock lock(mutex_);
    return entries_.find(corpusId) != entries_.end();
}

std::optional<RingPolicy> MultiCorpusRouter::policyFor(std::string_view corpusId) const {
    if (corpusId.empty()) {
        return std::nullopt;
    }
    std::shared_lock lock(mutex_);
    auto it = entries_.find(corpusId);
    if (it == entries_.end()) {
        return std::nullopt;
    }
    return it->second.policy;
}

std::size_t MultiCorpusRouter::corpusCount() const noexcept {
    std::shared_lock lock(mutex_);
    return entries_.size();
}

} // namespace yams::daemon::p2p
