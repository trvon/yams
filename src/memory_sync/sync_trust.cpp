// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/common/utf8_utils.h>
#include <yams/crypto/ed25519.h>
#include <yams/crypto/encoding.h>
#include <yams/crypto/kdf.h>
#include <yams/memory_sync/sync_trust.h>

#include <algorithm>
#include <array>
#include <cstdio>
#include <limits>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>
#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/rand.h>

namespace yams::memory_sync {
namespace {

constexpr std::size_t kMaxTokenBytes = std::size_t{16} * 1024;
constexpr std::size_t kMaxTrustedPeers = 8192;

yams::crypto::PkeyPtr readPublicKey(std::string_view pem) {
    auto res = yams::crypto::loadEd25519PublicKey(pem);
    return res ? std::move(res.value()) : nullptr;
}

yams::crypto::PkeyPtr readPrivateKey(std::string_view pem) {
    auto res = yams::crypto::loadEd25519PrivateKey(pem);
    return res ? std::move(res.value()) : nullptr;
}

auto extractRawPublicKey(EVP_PKEY* key) {
    return yams::crypto::extractEd25519RawPublicKey(key);
}

Result<std::string> signEd25519(EVP_PKEY* privateKey, std::string_view payload) {
    return yams::crypto::signEd25519Hex(privateKey, payload);
}

bool verifyEd25519(EVP_PKEY* publicKey, std::string_view payload, std::string_view sigHex) {
    return yams::crypto::verifyEd25519Hex(publicKey, payload, sigHex);
}

std::optional<std::uint64_t> readStrictUint64(const nlohmann::json& val) {
    if (val.is_number_unsigned()) {
        return val.get<std::uint64_t>();
    }
    if (val.is_number_integer()) {
        const auto signedVal = val.get<std::int64_t>();
        if (signedVal >= 0) {
            return static_cast<std::uint64_t>(signedVal);
        }
    }
    return std::nullopt;
}

std::optional<std::uint32_t> readStrictUint32(const nlohmann::json& val) {
    const auto u64 = readStrictUint64(val);
    if (!u64 || *u64 > std::numeric_limits<std::uint32_t>::max()) {
        return std::nullopt;
    }
    return static_cast<std::uint32_t>(*u64);
}

std::optional<std::int64_t> readStrictInt64(const nlohmann::json& val) {
    if (val.is_number_integer()) {
        if (val.is_number_unsigned()) {
            const auto u64 = val.get<std::uint64_t>();
            if (u64 > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
                return std::nullopt;
            }
            return static_cast<std::int64_t>(u64);
        }
        return val.get<std::int64_t>();
    }
    return std::nullopt;
}

} // namespace

std::string SyncInviteToken::canonicalPayload() const {
    const std::string nonceHex = yams::crypto::hexEncode(nonce);
    return nlohmann::json::array({"yams-sync-invite-v1", version, corpusId, epoch,
                                  std::string(syncRoleToString(role)), inviterNodeId, inviterPubKey,
                                  expiresAtUnixSec, nonceHex})
        .dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
}

Result<std::string> SyncInviteToken::toTokenString() const {
    if (version != kCurrentVersion || corpusId.empty() || epoch == 0 || inviterNodeId.empty() ||
        inviterPubKey.empty() || expiresAtUnixSec <= 0 || signatureHex.size() != 128) {
        return Error{ErrorCode::InvalidArgument, "invite token is incomplete"};
    }
    if (!yams::common::isValidUtf8(corpusId) || !yams::common::isValidUtf8(inviterNodeId) ||
        !yams::common::isValidUtf8(inviterPubKey) || !yams::common::isValidUtf8(signatureHex)) {
        return Error{ErrorCode::InvalidArgument, "invite token contains invalid UTF-8"};
    }
    const std::string nonceHex = yams::crypto::hexEncode(nonce);
    const nlohmann::json wire = {
        {"v", version},
        {"corpus_id", corpusId},
        {"epoch", epoch},
        {"role", std::string(syncRoleToString(role))},
        {"inviter_node_id", inviterNodeId},
        {"inviter_pub_key", inviterPubKey},
        {"expires_at", expiresAtUnixSec},
        {"nonce", nonceHex},
        {"sig", signatureHex},
    };
    const std::string dumped = wire.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
    if (dumped.size() > kMaxTokenBytes) {
        return Error{ErrorCode::InvalidArgument, "invite token exceeds size limit"};
    }
    return std::string(kWirePrefix) + yams::crypto::base64UrlEncode(dumped);
}

Result<SyncInviteToken> SyncInviteToken::fromTokenString(std::string_view encoded) {
    if (!encoded.starts_with(kWirePrefix) || encoded.size() > kMaxTokenBytes * 2) {
        return Error{ErrorCode::InvalidData, "invite token has invalid prefix or size"};
    }
    const auto decoded = yams::crypto::base64UrlDecode(encoded.substr(kWirePrefix.size()));
    if (!decoded || decoded->size() > kMaxTokenBytes) {
        return Error{ErrorCode::InvalidData, "invite token base64url payload is malformed"};
    }
    try {
        const auto json = nlohmann::json::parse(decoded->begin(), decoded->end());
        if (!json.is_object()) {
            return Error{ErrorCode::InvalidData, "invite token payload must be a JSON object"};
        }
        SyncInviteToken token;
        const auto parsedVersion = readStrictUint32(json.at("v"));
        if (!parsedVersion || *parsedVersion != kCurrentVersion) {
            return Error{ErrorCode::InvalidData, "unsupported invite token version"};
        }
        token.version = *parsedVersion;
        token.corpusId = json.at("corpus_id").get<std::string>();
        const auto parsedEpoch = readStrictUint64(json.at("epoch"));
        if (!parsedEpoch) {
            return Error{ErrorCode::InvalidData, "invite token epoch must be an unsigned integer"};
        }
        token.epoch = *parsedEpoch;
        const auto parsedRole = parseSyncRole(json.at("role").get<std::string>());
        if (!parsedRole) {
            return Error{ErrorCode::InvalidData, "invite token has unknown role"};
        }
        token.role = *parsedRole;
        token.inviterNodeId = json.at("inviter_node_id").get<std::string>();
        token.inviterPubKey = json.at("inviter_pub_key").get<std::string>();
        const auto parsedExpires = readStrictInt64(json.at("expires_at"));
        if (!parsedExpires) {
            return Error{ErrorCode::InvalidData,
                         "invite token expires_at must be a 64-bit integer"};
        }
        token.expiresAtUnixSec = *parsedExpires;
        const auto nonceBytes =
            yams::crypto::hexDecode(json.at("nonce").get<std::string>(), /*allowUppercase=*/false);
        if (!nonceBytes || nonceBytes->size() != token.nonce.size()) {
            return Error{ErrorCode::InvalidData, "invite token nonce is malformed"};
        }
        std::copy(nonceBytes->begin(), nonceBytes->end(), token.nonce.begin());
        token.signatureHex = json.at("sig").get<std::string>();
        if (token.corpusId.empty() || token.epoch == 0 || token.inviterNodeId.empty() ||
            token.inviterPubKey.empty() || token.expiresAtUnixSec <= 0 ||
            token.signatureHex.size() != 128) {
            return Error{ErrorCode::InvalidData, "invite token fields are incomplete"};
        }
        return token;
    } catch (const std::exception&) {
        return Error{ErrorCode::InvalidData, "invite token JSON is malformed"};
    }
}

bool SyncInviteToken::verifySignature() const noexcept {
    try {
        if (version != kCurrentVersion || corpusId.empty() || epoch == 0 || inviterNodeId.empty() ||
            inviterPubKey.empty() || expiresAtUnixSec <= 0) {
            return false;
        }
        if (!yams::common::isValidUtf8(corpusId) || !yams::common::isValidUtf8(inviterNodeId) ||
            !yams::common::isValidUtf8(inviterPubKey) || !yams::common::isValidUtf8(signatureHex)) {
            return false;
        }
        const auto pubKey = readPublicKey(inviterPubKey);
        if (!pubKey) {
            return false;
        }
        return verifyEd25519(pubKey.get(), canonicalPayload(), signatureHex);
    } catch (...) {
        return false;
    }
}

Result<std::string> deriveConfirmationCode(const SyncInviteToken& token,
                                           std::string_view joinerPubKeyPem) {
    if (token.corpusId.empty() || token.epoch == 0 || token.inviterNodeId.empty()) {
        return Error{ErrorCode::InvalidArgument, "invite token is incomplete for SAS derivation"};
    }
    if (!yams::common::isValidUtf8(token.corpusId) ||
        !yams::common::isValidUtf8(token.inviterNodeId) ||
        !yams::common::isValidUtf8(token.inviterPubKey) ||
        !yams::common::isValidUtf8(joinerPubKeyPem)) {
        return Error{ErrorCode::InvalidArgument, "invite token contains invalid UTF-8"};
    }
    const auto inviterKey = readPublicKey(token.inviterPubKey);
    const auto joinerKey = readPublicKey(joinerPubKeyPem);
    if (!inviterKey || !joinerKey) {
        return Error{ErrorCode::InvalidArgument,
                     "SAS confirmation requires valid Ed25519 public keys"};
    }
    const auto inviterRaw = extractRawPublicKey(inviterKey.get());
    const auto joinerRaw = extractRawPublicKey(joinerKey.get());
    if (!inviterRaw || !joinerRaw) {
        return Error{ErrorCode::InternalError, "failed to extract raw Ed25519 public keys"};
    }

    const std::string transcript =
        nlohmann::json::array({"yams-sync-sas-v1", token.corpusId, token.epoch,
                               std::string(syncRoleToString(token.role)), token.inviterNodeId,
                               yams::crypto::hexEncode(*inviterRaw),
                               yams::crypto::hexEncode(token.nonce),
                               yams::crypto::hexEncode(*joinerRaw)})
            .dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);

    auto digestRes = yams::crypto::sha256Raw(transcript);
    if (!digestRes) {
        return Error{ErrorCode::InternalError, "failed to hash SAS confirmation transcript"};
    }
    const auto& digest = digestRes.value();

    const std::uint32_t value = (static_cast<std::uint32_t>(digest[0]) << 24) |
                                (static_cast<std::uint32_t>(digest[1]) << 16) |
                                (static_cast<std::uint32_t>(digest[2]) << 8) |
                                static_cast<std::uint32_t>(digest[3]);
    const std::uint32_t code = value % 1000000U;
    char buf[8]{};
    std::snprintf(buf, sizeof(buf), "%06u", code);
    return std::string(buf, 6);
}

InviteRegistry::InviteRegistry(std::string corpusId, std::uint64_t epoch,
                               std::chrono::seconds defaultTtl, ClockFn clockFn)
    : corpusId_(std::move(corpusId)), epoch_(epoch), defaultTtl_(defaultTtl),
      clockFn_(std::move(clockFn)) {}

std::int64_t InviteRegistry::nowUnixSec() const {
    if (clockFn_) {
        return clockFn_();
    }
    return std::chrono::duration_cast<std::chrono::seconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

Result<void> InviteRegistry::addTrustedInviter(NodeId inviterNodeId,
                                               std::string inviterPublicKeyPem) {
    if (inviterNodeId.empty()) {
        return Error{ErrorCode::InvalidArgument, "trusted inviter node ID must not be empty"};
    }
    if (!readPublicKey(inviterPublicKeyPem)) {
        return Error{ErrorCode::InvalidArgument,
                     "trusted inviter public key is not a valid Ed25519 key"};
    }
    std::unique_lock lock(mutex_);
    trustedInviters_[std::move(inviterNodeId)] = std::move(inviterPublicKeyPem);
    return {};
}

Result<SyncInviteToken> InviteRegistry::issue(const NodeId& inviterNodeId,
                                              std::string_view inviterPrivateKeyPem,
                                              std::string_view inviterPublicKeyPem, SyncRole role,
                                              std::optional<std::chrono::seconds> ttlOverride) {
    if (corpusId_.empty() || epoch_ == 0 || inviterNodeId.empty()) {
        return Error{ErrorCode::InvalidArgument,
                     "invite issuance requires corpus identity and inviter node ID"};
    }
    const auto ttl = ttlOverride.value_or(defaultTtl_);
    if (ttl.count() <= 0) {
        return Error{ErrorCode::InvalidArgument, "invite TTL must be positive"};
    }
    const auto privKey = readPrivateKey(inviterPrivateKeyPem);
    const auto pubKey = readPublicKey(inviterPublicKeyPem);
    if (!privKey || !pubKey) {
        return Error{ErrorCode::InvalidArgument,
                     "invite issuance requires a valid Ed25519 key pair"};
    }
    const auto privRawPub = extractRawPublicKey(privKey.get());
    const auto pubRaw = extractRawPublicKey(pubKey.get());
    if (!privRawPub || !pubRaw || *privRawPub != *pubRaw) {
        return Error{ErrorCode::InvalidArgument,
                     "inviter private key does not match inviter public key"};
    }

    if (!yams::common::isValidUtf8(corpusId_) || !yams::common::isValidUtf8(inviterNodeId)) {
        return Error{ErrorCode::InvalidArgument,
                     "invite corpus or inviter ID contains invalid UTF-8"};
    }

    SyncInviteToken token;
    token.version = SyncInviteToken::kCurrentVersion;
    token.corpusId = corpusId_;
    token.epoch = epoch_;
    token.role = role;
    token.inviterNodeId = inviterNodeId;
    token.inviterPubKey = std::string(inviterPublicKeyPem);
    token.expiresAtUnixSec = nowUnixSec() + ttl.count();
    if (RAND_bytes(token.nonce.data(), static_cast<int>(token.nonce.size())) != 1) {
        return Error{ErrorCode::InternalError, "failed to generate cryptographic invite nonce"};
    }

    auto signedHex = signEd25519(privKey.get(), token.canonicalPayload());
    if (!signedHex) {
        return signedHex.error();
    }
    token.signatureHex = std::move(signedHex.value());

    {
        std::unique_lock lock(mutex_);
        if (!trustedInviters_.empty()) {
            const auto trustedIt = trustedInviters_.find(inviterNodeId);
            if (trustedIt == trustedInviters_.end()) {
                return Error{ErrorCode::Unauthorized, "inviter is not in trusted inviter set"};
            }
            const auto trustedKey = readPublicKey(trustedIt->second);
            const auto trustedRaw =
                trustedKey ? extractRawPublicKey(trustedKey.get()) : std::nullopt;
            if (!trustedRaw || *trustedRaw != *pubRaw) {
                return Error{ErrorCode::Unauthorized,
                             "inviter key does not match trusted inviter key"};
            }
        }
        nonces_[token.nonce] = TrackedNonce{
            .state = NonceState::Active,
            .expiresAtUnixSec = token.expiresAtUnixSec,
            .inviterNodeId = token.inviterNodeId,
            .inviterPubKey = token.inviterPubKey,
        };
    }
    return token;
}

Result<SyncInviteToken> InviteRegistry::verifyAndConsume(const SyncInviteToken& token) {
    if (token.version != SyncInviteToken::kCurrentVersion || token.corpusId != corpusId_ ||
        token.epoch != epoch_) {
        return Error{ErrorCode::Unauthorized, "invite token corpus or epoch mismatch"};
    }
    const std::int64_t now = nowUnixSec();
    if (token.isExpired(now)) {
        return Error{ErrorCode::Unauthorized, "invite token has expired"};
    }

    std::unique_lock lock(mutex_);
    const auto it = nonces_.find(token.nonce);
    if (it == nonces_.end()) {
        return Error{ErrorCode::Unauthorized,
                     "invite token nonce is unknown or was not issued by this registry"};
    }
    if (it->second.state == NonceState::Consumed) {
        return Error{ErrorCode::Unauthorized, "invite token has already been used"};
    }
    if (it->second.state == NonceState::Revoked) {
        return Error{ErrorCode::Unauthorized, "invite token has been revoked"};
    }
    if (it->second.inviterNodeId != token.inviterNodeId ||
        it->second.inviterPubKey != token.inviterPubKey) {
        return Error{ErrorCode::Unauthorized,
                     "invite token inviter does not match issued nonce binding"};
    }
    if (!trustedInviters_.empty()) {
        const auto trustedIt = trustedInviters_.find(token.inviterNodeId);
        if (trustedIt == trustedInviters_.end()) {
            return Error{ErrorCode::Unauthorized, "invite token inviter is not trusted"};
        }
        const auto trustedKey = readPublicKey(trustedIt->second);
        const auto tokenKey = readPublicKey(token.inviterPubKey);
        const auto trustedRaw = trustedKey ? extractRawPublicKey(trustedKey.get()) : std::nullopt;
        const auto tokenRaw = tokenKey ? extractRawPublicKey(tokenKey.get()) : std::nullopt;
        if (!trustedRaw || !tokenRaw || *trustedRaw != *tokenRaw) {
            return Error{ErrorCode::Unauthorized,
                         "invite token key does not match trusted inviter key"};
        }
    }
    if (!token.verifySignature()) {
        return Error{ErrorCode::Unauthorized, "invite token signature verification failed"};
    }
    it->second.state = NonceState::Consumed;
    return token;
}

Result<SyncInviteToken> InviteRegistry::verifyAndConsume(std::string_view tokenString) {
    auto parsed = SyncInviteToken::fromTokenString(tokenString);
    if (!parsed) {
        return Error{ErrorCode::Unauthorized, parsed.error().message};
    }
    return verifyAndConsume(parsed.value());
}

bool InviteRegistry::revoke(const std::array<std::uint8_t, 16>& nonce) {
    std::unique_lock lock(mutex_);
    auto it = nonces_.find(nonce);
    if (it == nonces_.end()) {
        nonces_.emplace(nonce,
                        TrackedNonce{.state = NonceState::Revoked,
                                     .expiresAtUnixSec = std::numeric_limits<std::int64_t>::max()});
        return true;
    }
    if (it->second.state == NonceState::Revoked) {
        return false;
    }
    it->second.state = NonceState::Revoked;
    return true;
}

std::size_t InviteRegistry::pruneExpired() {
    const std::int64_t now = nowUnixSec();
    std::unique_lock lock(mutex_);
    std::size_t pruned = 0;
    for (auto it = nonces_.begin(); it != nonces_.end();) {
        if (it->second.expiresAtUnixSec <= now) {
            it = nonces_.erase(it);
            ++pruned;
        } else {
            ++it;
        }
    }
    return pruned;
}

std::size_t InviteRegistry::activeCount() const {
    const std::int64_t now = nowUnixSec();
    std::shared_lock lock(mutex_);
    std::size_t count = 0;
    for (const auto& [nonce, tracked] : nonces_) {
        (void)nonce;
        if (tracked.state == NonceState::Active && tracked.expiresAtUnixSec > now) {
            ++count;
        }
    }
    return count;
}

RuntimeTrustStore::RuntimeTrustStore(const RuntimeTrustStore& other) {
    std::shared_lock lock(other.mutex_);
    peers_ = other.peers_;
}

RuntimeTrustStore& RuntimeTrustStore::operator=(const RuntimeTrustStore& other) {
    if (this == &other) {
        return *this;
    }
    std::scoped_lock lock(mutex_, other.mutex_);
    peers_ = other.peers_;
    return *this;
}

RuntimeTrustStore::RuntimeTrustStore(RuntimeTrustStore&& other) noexcept {
    std::unique_lock lock(other.mutex_);
    peers_ = std::move(other.peers_);
}

RuntimeTrustStore& RuntimeTrustStore::operator=(RuntimeTrustStore&& other) noexcept {
    if (this == &other) {
        return *this;
    }
    std::scoped_lock lock(mutex_, other.mutex_);
    peers_ = std::move(other.peers_);
    return *this;
}

Result<void> RuntimeTrustStore::enrollPeer(NodeId nodeId, std::string publicKeyPem, SyncRole role) {
    if (nodeId.empty()) {
        return Error{ErrorCode::InvalidArgument, "peer node ID must not be empty"};
    }
    if (!readPublicKey(publicKeyPem)) {
        return Error{ErrorCode::InvalidArgument, "peer public key is not a valid Ed25519 key"};
    }
    std::unique_lock lock(mutex_);
    if (!peers_.contains(nodeId) && peers_.size() >= kMaxTrustedPeers) {
        return Error{ErrorCode::ResourceExhausted, "runtime trust store peer limit reached"};
    }
    peers_[nodeId] = TrustedPeerRecord{
        .nodeId = nodeId,
        .publicKeyPem = std::move(publicKeyPem),
        .role = role,
        .revoked = false,
        .revokedAfterCounter = 0,
    };
    return {};
}

Result<void> RuntimeTrustStore::revokePeer(const NodeId& nodeId,
                                           std::uint64_t revokedAfterCounter) {
    std::unique_lock lock(mutex_);
    const auto it = peers_.find(nodeId);
    if (it == peers_.end()) {
        return Error{ErrorCode::NotFound, "peer is not enrolled in runtime trust store"};
    }
    if (it->second.revoked) {
        it->second.revokedAfterCounter =
            std::min(it->second.revokedAfterCounter, revokedAfterCounter);
    } else {
        it->second.revoked = true;
        it->second.revokedAfterCounter = revokedAfterCounter;
    }
    return {};
}

TrustDecision RuntimeTrustStore::authorizeRecord(const NodeId& nodeId,
                                                 std::uint64_t counter) const noexcept {
    try {
        std::shared_lock lock(mutex_);
        const auto it = peers_.find(nodeId);
        if (it == peers_.end()) {
            return TrustDecision::Unauthorized;
        }
        const auto& peer = it->second;
        if (peer.role == SyncRole::Reader) {
            return TrustDecision::ReaderWriteRejected;
        }
        if (peer.revoked) {
            return counter <= peer.revokedAfterCounter ? TrustDecision::Allowed
                                                       : TrustDecision::Revoked;
        }
        return TrustDecision::Allowed;
    } catch (...) {
        return TrustDecision::Unauthorized;
    }
}

std::optional<TrustedPeerRecord> RuntimeTrustStore::getPeer(const NodeId& nodeId) const {
    std::shared_lock lock(mutex_);
    const auto it = peers_.find(nodeId);
    if (it == peers_.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::vector<TrustedPeerRecord> RuntimeTrustStore::listPeers() const {
    std::shared_lock lock(mutex_);
    std::vector<TrustedPeerRecord> result;
    result.reserve(peers_.size());
    for (const auto& [id, peer] : peers_) {
        (void)id;
        result.push_back(peer);
    }
    return result;
}

nlohmann::json RuntimeTrustStore::toJson() const {
    std::shared_lock lock(mutex_);
    nlohmann::json peersJson = nlohmann::json::array();
    for (const auto& [id, peer] : peers_) {
        (void)id;
        peersJson.push_back({
            {"node_id", peer.nodeId},
            {"public_key_pem", peer.publicKeyPem},
            {"role", std::string(syncRoleToString(peer.role))},
            {"revoked", peer.revoked},
            {"revoked_after_counter", peer.revokedAfterCounter},
        });
    }
    return nlohmann::json{
        {"schema_version", kJsonSchemaVersion},
        {"peers", std::move(peersJson)},
    };
}

Result<RuntimeTrustStore> RuntimeTrustStore::fromJson(const nlohmann::json& json) {
    try {
        if (!json.is_object() || !json.contains("schema_version")) {
            return Error{ErrorCode::InvalidData, "unsupported runtime trust store schema version"};
        }
        const auto schemaVersion = readStrictUint32(json.at("schema_version"));
        if (!schemaVersion || *schemaVersion != kJsonSchemaVersion) {
            return Error{ErrorCode::InvalidData, "unsupported runtime trust store schema version"};
        }
        const auto& peersJson = json.at("peers");
        if (!peersJson.is_array() || peersJson.size() > kMaxTrustedPeers) {
            return Error{ErrorCode::InvalidData,
                         "runtime trust store peers array is invalid or oversized"};
        }
        RuntimeTrustStore store;
        for (const auto& entry : peersJson) {
            if (!entry.is_object()) {
                return Error{ErrorCode::InvalidData,
                             "runtime trust store entry must be a JSON object"};
            }
            const auto nodeId = entry.at("node_id").get<std::string>();
            const auto pubKey = entry.at("public_key_pem").get<std::string>();
            const auto roleStr = entry.at("role").get<std::string>();
            const auto role = parseSyncRole(roleStr);
            if (!role) {
                return Error{ErrorCode::InvalidData, "runtime trust store entry has invalid role"};
            }
            if (auto enrolled = store.enrollPeer(nodeId, pubKey, *role); !enrolled) {
                return enrolled.error();
            }
            bool revokedFlag = false;
            if (const auto revokedIt = entry.find("revoked"); revokedIt != entry.end()) {
                if (!revokedIt->is_boolean()) {
                    return Error{ErrorCode::InvalidData,
                                 "runtime trust store revoked field must be boolean"};
                }
                revokedFlag = revokedIt->get<bool>();
            }
            if (revokedFlag) {
                std::uint64_t revokedAfter = 0;
                if (const auto counterIt = entry.find("revoked_after_counter");
                    counterIt != entry.end()) {
                    const auto parsedCounter = readStrictUint64(*counterIt);
                    if (!parsedCounter) {
                        return Error{ErrorCode::InvalidData,
                                     "runtime trust store revoked_after_counter must be unsigned"};
                    }
                    revokedAfter = *parsedCounter;
                }
                if (auto revoked = store.revokePeer(nodeId, revokedAfter); !revoked) {
                    return revoked.error();
                }
            }
        }
        return store;
    } catch (const std::exception&) {
        return Error{ErrorCode::InvalidData, "runtime trust store JSON is malformed"};
    }
}

std::string RuntimeTrustStore::toJsonString() const {
    return toJson().dump();
}

Result<RuntimeTrustStore> RuntimeTrustStore::fromJsonString(std::string_view jsonText) {
    try {
        return fromJson(nlohmann::json::parse(jsonText));
    } catch (const std::exception&) {
        return Error{ErrorCode::InvalidData, "runtime trust store JSON text is malformed"};
    }
}

} // namespace yams::memory_sync
