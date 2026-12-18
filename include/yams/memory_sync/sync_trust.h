// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

#include <array>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <vector>

#include <nlohmann/json.hpp>

#include <yams/core/types.h>
#include <yams/memory_sync/version_vector.h>

namespace yams::memory_sync {

enum class SyncRole : std::uint8_t {
    Writer = 0,
    Reader = 1,
};

[[nodiscard]] constexpr std::string_view syncRoleToString(SyncRole role) noexcept {
    switch (role) {
        case SyncRole::Writer:
            return "writer";
        case SyncRole::Reader:
            return "reader";
    }
    return "reader";
}

[[nodiscard]] inline std::optional<SyncRole> parseSyncRole(std::string_view value) noexcept {
    if (value == "writer") {
        return SyncRole::Writer;
    }
    if (value == "reader") {
        return SyncRole::Reader;
    }
    return std::nullopt;
}

/// Single-use, short-lived signed invite token bound to one corpus, epoch, and role.
struct SyncInviteToken {
    static constexpr std::uint32_t kCurrentVersion = 1;
    static constexpr std::string_view kWirePrefix = "yams-invite-v1:";

    std::uint32_t version{kCurrentVersion};
    std::string corpusId;
    std::uint64_t epoch{0};
    SyncRole role{SyncRole::Reader};
    NodeId inviterNodeId;
    std::string inviterPubKey; // PEM-encoded Ed25519 public key
    std::int64_t expiresAtUnixSec{0};
    std::array<std::uint8_t, 16> nonce{};
    std::string signatureHex; // 64-byte Ed25519 signature encoded as 128 lowercase hex chars

    /// Canonical signed payload bytes covering every bound invite field.
    [[nodiscard]] std::string canonicalPayload() const;

    /// Canonical wire serialization (`yams-invite-v1:<base64url>`).
    [[nodiscard]] Result<std::string> toTokenString() const;

    /// Parse and structurally validate a wire-serialized invite token.
    static Result<SyncInviteToken> fromTokenString(std::string_view encoded);

    /// Verify the Ed25519 signature against `inviterPubKey` and `canonicalPayload()`.
    [[nodiscard]] bool verifySignature() const noexcept;

    /// Returns true if the token has expired at `nowUnixSec`.
    [[nodiscard]] bool isExpired(std::int64_t nowUnixSec) const noexcept {
        return expiresAtUnixSec <= 0 || nowUnixSec >= expiresAtUnixSec;
    }
};

/// Derive a deterministic 6-digit SAS confirmation code ("000000".."999999") via SHA-256
/// over the canonical transcript binding the invite token and joiner's Ed25519 public key.
[[nodiscard]] Result<std::string> deriveConfirmationCode(const SyncInviteToken& token,
                                                         std::string_view joinerPubKeyPem);

/// Thread-safe registry that issues, verifies, consumes (single-use), revokes, and prunes
/// short-lived corpus invite tokens.
class InviteRegistry {
public:
    static constexpr std::chrono::seconds kDefaultTtl{std::chrono::minutes{10}};

    using ClockFn = std::function<std::int64_t()>;

    InviteRegistry(std::string corpusId, std::uint64_t epoch,
                   std::chrono::seconds defaultTtl = kDefaultTtl, ClockFn clockFn = {});

    /// Issue and sign a new single-use invite token for this corpus and epoch.
    [[nodiscard]] Result<SyncInviteToken>
    issue(const NodeId& inviterNodeId, std::string_view inviterPrivateKeyPem,
          std::string_view inviterPublicKeyPem, SyncRole role,
          std::optional<std::chrono::seconds> ttlOverride = std::nullopt);

    /// Restrict issuance and verification to an explicit set of trusted inviter public keys.
    /// When non-empty, `issue()` and `verifyAndConsume()` reject any inviter not in this map.
    [[nodiscard]] Result<void> addTrustedInviter(NodeId inviterNodeId,
                                                 std::string inviterPublicKeyPem);

    /// Verify signature, expiry, corpus/epoch binding, trusted inviter binding, and single-use
    /// consumption of a nonce issued by this registry. Rejects unknown, replayed, expired,
    /// revoked, mismatched, or tampered tokens with `ErrorCode::Unauthorized`.
    [[nodiscard]] Result<SyncInviteToken> verifyAndConsume(const SyncInviteToken& token);

    /// Parse wire token string and call `verifyAndConsume`.
    [[nodiscard]] Result<SyncInviteToken> verifyAndConsume(std::string_view tokenString);

    /// Explicitly revoke an invite by its 16-byte nonce so it can never be redeemed.
    /// Returns true if the nonce was newly revoked.
    bool revoke(const std::array<std::uint8_t, 16>& nonce);

    /// Remove expired entries from internal tracking tables. Returns number of entries pruned.
    std::size_t pruneExpired();

    /// Number of locally issued invites that are currently active (not expired, consumed, or
    /// revoked).
    [[nodiscard]] std::size_t activeCount() const;

    [[nodiscard]] const std::string& corpusId() const noexcept { return corpusId_; }
    [[nodiscard]] std::uint64_t epoch() const noexcept { return epoch_; }
    [[nodiscard]] std::chrono::seconds defaultTtl() const noexcept { return defaultTtl_; }

private:
    enum class NonceState : std::uint8_t {
        Active = 0,
        Consumed = 1,
        Revoked = 2,
    };

    struct TrackedNonce {
        NonceState state{NonceState::Active};
        std::int64_t expiresAtUnixSec{0};
        NodeId inviterNodeId{};
        std::string inviterPubKey{};
    };

    [[nodiscard]] std::int64_t nowUnixSec() const;

    std::string corpusId_;
    std::uint64_t epoch_{0};
    std::chrono::seconds defaultTtl_{kDefaultTtl};
    ClockFn clockFn_;
    mutable std::shared_mutex mutex_;
    std::map<NodeId, std::string> trustedInviters_;
    std::map<std::array<std::uint8_t, 16>, TrackedNonce> nonces_;
};

/// Decision returned by `RuntimeTrustStore::authorizeRecord`.
enum class TrustDecision : std::uint8_t {
    Allowed = 0,
    Unauthorized = 1,
    ReaderWriteRejected = 2,
    Revoked = 3,
};

struct TrustedPeerRecord {
    NodeId nodeId;
    std::string publicKeyPem;
    SyncRole role{SyncRole::Reader};
    bool revoked{false};
    std::uint64_t revokedAfterCounter{0};
};

/// Thread-safe, runtime-mutable peer trust store supporting dynamic enrollment,
/// counter-bounded revocation, reader-role enforcement, and JSON persistence.
class RuntimeTrustStore {
public:
    static constexpr std::uint32_t kJsonSchemaVersion = 1;

    RuntimeTrustStore() = default;
    RuntimeTrustStore(const RuntimeTrustStore& other);
    RuntimeTrustStore& operator=(const RuntimeTrustStore& other);
    RuntimeTrustStore(RuntimeTrustStore&& other) noexcept;
    RuntimeTrustStore& operator=(RuntimeTrustStore&& other) noexcept;

    /// Enroll or update a peer at runtime (via verified invite token or owner action).
    [[nodiscard]] Result<void> enrollPeer(NodeId nodeId, std::string publicKeyPem, SyncRole role);

    /// Mark an enrolled peer revoked for all counters strictly greater than `revokedAfterCounter`.
    /// Historical records with `counter <= revokedAfterCounter` remain valid. Revocation cutoffs
    /// are monotonic: a subsequent call cannot raise an already-set cutoff.
    [[nodiscard]] Result<void> revokePeer(const NodeId& nodeId, std::uint64_t revokedAfterCounter);

    /// Authorize an incoming record from `nodeId` at monotonic writer `counter`.
    /// - Unknown peer -> `TrustDecision::Unauthorized`
    /// - `Reader` role -> `TrustDecision::ReaderWriteRejected` (must NOT quarantine writer/corpus)
    /// - Active `Writer` -> `TrustDecision::Allowed`
    /// - Revoked `Writer` -> `Allowed` if `counter <= revokedAfterCounter`, else `Revoked`
    [[nodiscard]] TrustDecision authorizeRecord(const NodeId& nodeId,
                                                std::uint64_t counter) const noexcept;

    /// Local publish gate: readers cannot publish local records.
    [[nodiscard]] static constexpr bool canLocalPublish(SyncRole localRole) noexcept {
        return localRole == SyncRole::Writer;
    }

    /// Lookup a peer record by node ID.
    [[nodiscard]] std::optional<TrustedPeerRecord> getPeer(const NodeId& nodeId) const;

    /// Snapshot all peers in deterministic nodeId order.
    [[nodiscard]] std::vector<TrustedPeerRecord> listPeers() const;

    /// Serialize trust store to JSON for persistence across restarts.
    [[nodiscard]] nlohmann::json toJson() const;

    /// Deserialize trust store from JSON, validating all public keys and roles.
    static Result<RuntimeTrustStore> fromJson(const nlohmann::json& json);

    [[nodiscard]] std::string toJsonString() const { return toJson().dump(); }
    static Result<RuntimeTrustStore> fromJsonString(std::string_view jsonText);

private:
    mutable std::shared_mutex mutex_;
    std::map<NodeId, TrustedPeerRecord> peers_;
};

} // namespace yams::memory_sync
