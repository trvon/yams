// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 YAMS Contributors

#include "mobile_sync.h"

#include <yams/api/content_store.h>
#include <yams/common/fs_utils.h>
#include <yams/common/utf8_utils.h>
#include <yams/crypto/ed25519.h>
#include <yams/crypto/encoding.h>
#include <yams/crypto/hasher.h>
#include <yams/crypto/openssl_raii.h>
#include <yams/daemon/p2p/embedded_sync_client.h>
#include <yams/daemon/p2p/p2p_protocol.h>
#include <yams/daemon/p2p/p2p_transport.h>
#include <yams/memory_sync/content_blob_sync.h>
#include <yams/memory_sync/mailbox_bridge.h>
#include <yams/memory_sync/memory_sync.h>
#include <yams/memory_sync/memory_sync_service.h>
#include <yams/memory_sync/pairing_uri.h>
#include <yams/memory_sync/sync_trust.h>
#include <yams/memory_sync/writer_auth.h>
#include <yams/metadata/metadata_repository.h>
#include <yams/metadata/metadata_sync_adapter.h>
#include <yams/metadata/path_utils.h>
#include <yams/storage/mailbox_http_backend.h>
#include <yams/storage/storage_backend.h>

#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <openssl/bio.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/sha.h>
#include <openssl/x509.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace yams::mobile::sync {

namespace {

constexpr int kProtocolVersion = 1;
constexpr std::int64_t kDefaultInviteTtlSec = 600;
constexpr std::int64_t kMaxInviteTtlSec = std::int64_t{86400} * 30;
constexpr std::uint16_t kDefaultPort = 8443;
constexpr std::size_t kMaxRequestJsonBytes = std::size_t{64} * 1024;
constexpr std::int64_t kDefaultSyncTimeoutMs = 15000;
constexpr std::int64_t kDefaultRemoteSearchTimeoutMs = 10000;
constexpr std::int64_t kMinRemoteQueryTimeoutMs = 1000;
constexpr std::int64_t kMinSessionTimeoutMs = 30000;
constexpr std::int64_t kMinSyncTimeoutMs = 100;
constexpr std::int64_t kMaxSyncTimeoutMs = 60000;
constexpr std::size_t kMaxOutboundPublishDocsPerCycle = 500U;
constexpr std::size_t kMaxFtsIndexBytes = std::size_t{2} * 1024 * 1024;

std::int64_t nowUnixSec() {
    return std::chrono::duration_cast<std::chrono::seconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

Result<bool> boolOption(const nlohmann::json& req, std::initializer_list<const char*> keys,
                        bool defaultValue) {
    std::optional<bool> parsed;
    for (const char* key : keys) {
        const auto it = req.find(key);
        if (it == req.end()) {
            continue;
        }
        if (!it->is_boolean()) {
            return Error{ErrorCode::InvalidArgument, std::string(key) + " must be a boolean"};
        }
        if (!parsed.has_value()) {
            parsed = it->get<bool>();
        } else {
            parsed = *parsed || it->get<bool>();
        }
    }
    return parsed.value_or(defaultValue);
}

Result<std::string> stringOption(const nlohmann::json& req, std::initializer_list<const char*> keys,
                                 std::string defaultValue = {}) {
    for (const char* key : keys) {
        const auto it = req.find(key);
        if (it == req.end()) {
            continue;
        }
        if (!it->is_string()) {
            return Error{ErrorCode::InvalidArgument, std::string(key) + " must be a string"};
        }
        return it->get<std::string>();
    }
    return defaultValue;
}

Result<std::int64_t> timeoutOption(const nlohmann::json& req,
                                   std::initializer_list<const char*> keys,
                                   std::int64_t defaultValue, std::int64_t minValue,
                                   std::int64_t maxValue) {
    for (const char* key : keys) {
        const auto it = req.find(key);
        if (it == req.end()) {
            continue;
        }
        if (!it->is_number_integer()) {
            return Error{ErrorCode::InvalidArgument, std::string(key) + " must be an integer"};
        }
        return std::clamp(it->get<std::int64_t>(), minValue, maxValue);
    }
    return defaultValue;
}

Result<std::array<std::uint8_t, 16>> generateRandomBytes16() {
    std::array<std::uint8_t, 16> bytes{};
    if (auto res = yams::crypto::randomBytes(bytes); !res) {
        return res.error();
    }
    return bytes;
}

bool isValidIdentifier(std::string_view id) {
    if (id.empty() || id.size() > 128U) {
        return false;
    }
    return std::all_of(id.begin(), id.end(), [](unsigned char c) {
        return std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == ':';
    });
}

bool isValidHost(std::string_view host) {
    if (host.empty() || host.size() > 253U) {
        return false;
    }
    return std::all_of(host.begin(), host.end(), [](unsigned char c) {
        return std::isalnum(c) || c == '-' || c == '.' || c == ':';
    });
}

Result<nlohmann::json> parseRequestObject(std::string_view requestJson) {
    if (requestJson.size() > kMaxRequestJsonBytes) {
        return Error{ErrorCode::InvalidArgument, "request_json exceeds maximum allowed size"};
    }
    auto req = nlohmann::json::parse(requestJson, nullptr, false);
    if (req.is_discarded() || !req.is_object()) {
        return Error{ErrorCode::InvalidArgument, "request_json must be a valid JSON object"};
    }
    return req;
}

struct PeerRecord {
    std::string nodeId;
    std::string publicKeyPem;
    std::string role = "writer";
    std::string host;
    std::uint16_t port = kDefaultPort;
    std::string corpusId;
    std::uint64_t epoch = 1;
    std::string mailboxUrl;
    std::int64_t enrolledAtUnixSec = 0;
    bool revoked = false;
    std::uint64_t revokedAfterCounter = 0;
};

struct IssuedInviteRecord {
    std::string nonceHex;
    std::string corpusId;
    std::uint64_t epoch = 1;
    std::string role = "writer";
    std::int64_t expiresAtUnixSec = 0;
    bool used = false;
};

struct PersistedSyncState {
    int protocolVersion = kProtocolVersion;
    std::string corpusId = "default";
    std::uint64_t epoch = 1;
    std::string localNodeId;
    std::string localRole = "writer";
    std::string localPrivateKeyPem;
    std::string localPublicKeyPem;
    bool onDeviceOnly = false;
    std::uint64_t pendingDeltas = 0;
    std::int64_t lastSyncUnixSec = 0;
    std::string lastError;
    std::string lastErrorStage;
    std::unordered_map<std::string, PeerRecord> peers;
    std::unordered_map<std::string, IssuedInviteRecord> issuedInvites;
    std::set<std::string> usedNonces;

    PersistedSyncState() = default;
    PersistedSyncState(const PersistedSyncState&) = default;
    PersistedSyncState& operator=(const PersistedSyncState&) = default;
    PersistedSyncState(PersistedSyncState&&) noexcept = default;
    PersistedSyncState& operator=(PersistedSyncState&&) noexcept = default;

    ~PersistedSyncState() noexcept {
        if (!localPrivateKeyPem.empty()) {
            OPENSSL_cleanse(localPrivateKeyPem.data(), localPrivateKeyPem.size());
        }
    }
};

void pruneExpiredInvites(PersistedSyncState& state, std::int64_t now) {
    for (auto it = state.issuedInvites.begin(); it != state.issuedInvites.end();) {
        if (it->second.expiresAtUnixSec <= now) {
            it = state.issuedInvites.erase(it);
        } else {
            ++it;
        }
    }
}

nlohmann::json peerToJson(const PeerRecord& peer) {
    return nlohmann::json{
        {"nodeId", peer.nodeId},
        {"publicKeyPem", peer.publicKeyPem},
        {"role", peer.role},
        {"host", peer.host},
        {"port", peer.port},
        {"corpusId", peer.corpusId},
        {"epoch", peer.epoch},
        {"mailboxUrl", peer.mailboxUrl},
        {"enrolledAtUnixSec", peer.enrolledAtUnixSec},
        {"revoked", peer.revoked},
        {"revokedAfterCounter", peer.revokedAfterCounter},
    };
}

nlohmann::json stateToJson(const PersistedSyncState& state) {
    nlohmann::json peersArr = nlohmann::json::array();
    std::vector<std::string> peerIds;
    peerIds.reserve(state.peers.size());
    for (const auto& [id, _] : state.peers) {
        peerIds.push_back(id);
    }
    std::sort(peerIds.begin(), peerIds.end());
    for (const auto& id : peerIds) {
        peersArr.push_back(peerToJson(state.peers.at(id)));
    }

    nlohmann::json invitesArr = nlohmann::json::array();
    for (const auto& [_, inv] : state.issuedInvites) {
        invitesArr.push_back({
            {"nonceHex", inv.nonceHex},
            {"corpusId", inv.corpusId},
            {"epoch", inv.epoch},
            {"role", inv.role},
            {"expiresAtUnixSec", inv.expiresAtUnixSec},
            {"used", inv.used},
        });
    }

    nlohmann::json usedArr = nlohmann::json::array();
    for (const auto& nonce : state.usedNonces) {
        usedArr.push_back(nonce);
    }

    return nlohmann::json{
        {"protocolVersion", state.protocolVersion},
        {"corpusId", state.corpusId},
        {"epoch", state.epoch},
        {"localNodeId", state.localNodeId},
        {"localRole", state.localRole},
        {"localPrivateKeyPem", state.localPrivateKeyPem},
        {"localPublicKeyPem", state.localPublicKeyPem},
        {"onDeviceOnly", state.onDeviceOnly},
        {"pendingDeltas", state.pendingDeltas},
        {"lastSyncUnixSec", state.lastSyncUnixSec},
        {"lastError", state.lastError},
        {"lastErrorStage", state.lastErrorStage},
        {"peers", std::move(peersArr)},
        {"issuedInvites", std::move(invitesArr)},
        {"usedNonces", std::move(usedArr)},
    };
}

Result<void> saveState(const std::filesystem::path& path, const PersistedSyncState& state) {
    std::string serialized = stateToJson(state).dump(2);
    yams::crypto::ScopedCleanse cleanseSerialized(serialized);
    return yams::common::atomicWriteFile(
        path, serialized,
        {.restrictiveMode = true, .preservePermissions = false, .fsyncFile = true});
}

Result<PersistedSyncState> loadOrInitState(const std::filesystem::path& path) {
    PersistedSyncState state;
    bool needsSave = false;

    std::error_code ec;
    if (std::filesystem::exists(path, ec) && !ec) {
        std::ifstream in(path, std::ios::binary);
        if (!in) {
            return Error{ErrorCode::IOError, "failed to open sync state file for reading"};
        }
        auto parsed = nlohmann::json::parse(in, nullptr, false);
        if (parsed.is_discarded() || !parsed.is_object()) {
            return Error{ErrorCode::InvalidData, "sync state file contains invalid JSON"};
        }

        state.protocolVersion = parsed.value("protocolVersion", kProtocolVersion);
        state.corpusId = parsed.value("corpusId", std::string("default"));
        state.epoch = parsed.value("epoch", std::uint64_t{1});
        state.localNodeId = parsed.value("localNodeId", std::string{});
        state.localRole = parsed.value("localRole", std::string("writer"));
        state.localPrivateKeyPem = parsed.value("localPrivateKeyPem", std::string{});
        state.localPublicKeyPem = parsed.value("localPublicKeyPem", std::string{});
        state.onDeviceOnly = parsed.value("onDeviceOnly", false);
        state.pendingDeltas = parsed.value("pendingDeltas", std::uint64_t{0});
        state.lastSyncUnixSec = parsed.value("lastSyncUnixSec", std::int64_t{0});
        state.lastError = parsed.value("lastError", std::string{});
        state.lastErrorStage = parsed.value("lastErrorStage", std::string{});

        if (!yams::memory_sync::parseSyncRole(state.localRole).has_value()) {
            state.localRole = "writer";
        }

        if (parsed.contains("peers") && parsed["peers"].is_array()) {
            for (const auto& entry : parsed["peers"]) {
                if (!entry.is_object()) {
                    continue;
                }
                PeerRecord peer;
                peer.nodeId = entry.value("nodeId", std::string{});
                peer.publicKeyPem = entry.value("publicKeyPem", std::string{});
                if (peer.nodeId.empty()) {
                    continue;
                }
                peer.role = entry.value("role", std::string("writer"));
                peer.host = entry.value("host", std::string{});
                peer.port = static_cast<std::uint16_t>(
                    entry.value("port", static_cast<std::uint32_t>(kDefaultPort)));
                peer.corpusId = entry.value("corpusId", state.corpusId);
                peer.epoch = entry.value("epoch", std::uint64_t{1});
                peer.mailboxUrl = entry.value("mailboxUrl", std::string{});
                peer.enrolledAtUnixSec = entry.value("enrolledAtUnixSec", std::int64_t{0});
                peer.revoked = entry.value("revoked", false);
                peer.revokedAfterCounter = entry.value("revokedAfterCounter", std::uint64_t{0});
                state.peers[peer.nodeId] = std::move(peer);
            }
        }

        if (parsed.contains("issuedInvites") && parsed["issuedInvites"].is_array()) {
            for (const auto& entry : parsed["issuedInvites"]) {
                if (!entry.is_object()) {
                    continue;
                }
                IssuedInviteRecord inv;
                inv.nonceHex = entry.value("nonceHex", std::string{});
                if (inv.nonceHex.empty()) {
                    continue;
                }
                inv.corpusId = entry.value("corpusId", state.corpusId);
                inv.epoch = entry.value("epoch", std::uint64_t{1});
                inv.role = entry.value("role", std::string("writer"));
                inv.expiresAtUnixSec = entry.value("expiresAtUnixSec", std::int64_t{0});
                inv.used = entry.value("used", false);
                state.issuedInvites[inv.nonceHex] = std::move(inv);
            }
        }

        if (parsed.contains("usedNonces") && parsed["usedNonces"].is_array()) {
            for (const auto& entry : parsed["usedNonces"]) {
                if (entry.is_string()) {
                    state.usedNonces.insert(entry.get<std::string>());
                }
            }
        }
    } else {
        needsSave = true;
    }

    if (state.localNodeId.empty()) {
        auto rnd = generateRandomBytes16();
        if (!rnd) {
            return rnd.error();
        }
        state.localNodeId = "node-" + yams::crypto::hexEncode(
                                          std::span<const std::uint8_t>(rnd.value().data(), 8U));
        needsSave = true;
    }
    if (state.localPrivateKeyPem.empty() || state.localPublicKeyPem.empty() ||
        !yams::crypto::loadEd25519PrivateKey(state.localPrivateKeyPem) ||
        !yams::crypto::loadEd25519PublicKey(state.localPublicKeyPem)) {
        auto kp = yams::crypto::generateEd25519KeyPairPem();
        if (!kp) {
            return kp.error();
        }
        state.localPrivateKeyPem = std::move(kp.value().privateKeyPem);
        state.localPublicKeyPem = std::move(kp.value().publicKeyPem);
        needsSave = true;
    }

    if (needsSave) {
        if (auto saved = saveState(path, state); !saved) {
            return saved.error();
        }
    }

    return state;
}

Result<std::string> computeSpkiPinFromPublicKeyPem(std::string_view publicKeyPem) {
    auto keyRes = yams::crypto::loadEd25519PublicKey(publicKeyPem);
    if (!keyRes) {
        return Error{ErrorCode::InvalidData, "peer Ed25519 public key PEM is invalid"};
    }
    auto& key = keyRes.value();
    unsigned char* der = nullptr;
    const int derLen = i2d_PUBKEY(key.get(), &der);
    if (derLen <= 0 || der == nullptr) {
        return Error{ErrorCode::InternalError, "failed to DER-encode peer public key"};
    }
    std::array<unsigned char, SHA256_DIGEST_LENGTH> digest{};
    SHA256(der, static_cast<std::size_t>(derLen), digest.data());
    OPENSSL_free(der);
    return yams::crypto::hexEncode(std::span<const std::uint8_t>(digest.data(), digest.size()));
}

Result<std::shared_ptr<const yams::memory_sync::WriterAuthenticator>>
buildWriterAuthenticator(const PersistedSyncState& state, const std::string& corpusId,
                         std::uint64_t epoch) {
    yams::memory_sync::WriterAuthConfig cfg;
    cfg.required = true;
    cfg.localWriterId = state.localNodeId;
    cfg.localKeyId = state.localNodeId + "-v1";
    cfg.localPrivateKeyPem = state.localPrivateKeyPem;
    cfg.trustedKeys.push_back(yams::memory_sync::TrustedWriterKey{
        .writerId = state.localNodeId,
        .keyId = state.localNodeId + "-v1",
        .publicKeyPem = state.localPublicKeyPem,
        .revoked = false,
    });
    for (const auto& [_, peer] : state.peers) {
        if (peer.publicKeyPem.empty()) {
            continue;
        }
        cfg.trustedKeys.push_back(yams::memory_sync::TrustedWriterKey{
            .writerId = peer.nodeId,
            .keyId = peer.nodeId + "-v1",
            .publicKeyPem = peer.publicKeyPem,
            .revoked = peer.revoked,
        });
    }
    return yams::memory_sync::WriterAuthenticator::create(std::move(cfg), corpusId, epoch);
}

Result<std::shared_ptr<yams::memory_sync::RuntimeTrustStore>>
buildRuntimeTrustStore(const PersistedSyncState& state) {
    auto store = std::make_shared<yams::memory_sync::RuntimeTrustStore>();
    const auto localRole = yams::memory_sync::parseSyncRole(state.localRole)
                               .value_or(yams::memory_sync::SyncRole::Reader);
    if (auto enrolled = store->enrollPeer(state.localNodeId, state.localPublicKeyPem, localRole);
        !enrolled) {
        return enrolled.error();
    }
    for (const auto& [_, peer] : state.peers) {
        if (peer.publicKeyPem.empty()) {
            continue;
        }
        // Preserve each enrolled peer's persisted role (reader vs writer), failing closed to
        // Reader on unrecognized values; counter-bounded revocations are enforced below.
        const auto peerRole = yams::memory_sync::parseSyncRole(peer.role).value_or(
            yams::memory_sync::SyncRole::Reader);
        if (auto enrolled = store->enrollPeer(peer.nodeId, peer.publicKeyPem, peerRole);
            !enrolled) {
            return enrolled.error();
        }
        if (peer.revoked) {
            if (auto revoked = store->revokePeer(peer.nodeId, peer.revokedAfterCounter); !revoked) {
                return revoked.error();
            }
        }
    }
    return store;
}

bool isHttpUrl(std::string_view url) {
    return url.starts_with("http://") || url.starts_with("https://");
}

std::optional<std::filesystem::path> parseFileMailboxPath(std::string_view url) {
    constexpr std::string_view kFilePrefix = "file://";
    if (url.starts_with(kFilePrefix)) {
        const auto rest = url.substr(kFilePrefix.size());
        if (!rest.empty()) {
            return std::filesystem::path(rest);
        }
    }
    return std::nullopt;
}

std::string formatLanConnectionString(const PeerRecord& peer, const std::string& corpusId,
                                      std::uint64_t epoch, std::string_view spkiPin) {
    const bool bracket = peer.host.find(':') != std::string::npos;
    std::string uri = "yams://" + (bracket ? ("[" + peer.host + "]") : peer.host) + ":" +
                      std::to_string(peer.port) + "?corpus=" + corpusId +
                      "&epoch=" + std::to_string(epoch);
    if (!spkiPin.empty()) {
        uri += "&pin=" + std::string(spkiPin);
    }
    uri += "&remember=false";
    return uri;
}

std::string sanitizeCorpusDirComponent(std::string_view corpusId) {
    std::string sanitized;
    sanitized.reserve(std::min<std::size_t>(corpusId.size(), 64U));
    for (unsigned char c : corpusId) {
        if (sanitized.size() >= 64U) {
            break;
        }
        if (std::isalnum(c) || c == '-' || c == '_') {
            sanitized.push_back(static_cast<char>(c));
        } else {
            sanitized.push_back('_');
        }
    }
    if (sanitized.empty()) {
        sanitized = "corpus";
    }
    return sanitized;
}

std::filesystem::path resolveCorpusSyncStorePath(const std::filesystem::path& dataDir,
                                                 const std::string& corpusId, std::uint64_t epoch,
                                                 const std::string& primaryCorpusId,
                                                 std::uint64_t primaryEpoch) {
    if (corpusId == primaryCorpusId && epoch == primaryEpoch) {
        return dataDir / "sync_store";
    }
    return dataDir / "sync_store_corpora" /
           (sanitizeCorpusDirComponent(corpusId) + "_e" + std::to_string(epoch));
}

bool isTextLikeForFts(std::string_view mimeType, std::span<const std::byte> bytes) {
    if (bytes.empty() || bytes.size() > kMaxFtsIndexBytes) {
        return false;
    }
    if (!mimeType.empty() && !mimeType.starts_with("text/") && mimeType != "application/json" &&
        mimeType != "application/xml" && mimeType != "application/javascript" &&
        mimeType != "application/x-yaml" && mimeType != "application/markdown" &&
        mimeType != "application/octet-stream") {
        return false;
    }
    // Reject obvious binary payloads containing NUL bytes.
    const std::size_t probeLen = std::min<std::size_t>(bytes.size(), 4096U);
    for (std::size_t i = 0; i < probeLen; ++i) {
        if (bytes[i] == std::byte{0}) {
            return false;
        }
    }
    return true;
}

std::string base64Encode(std::span<const std::byte> bytes) {
    static constexpr char kAlphabet[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    out.reserve(((bytes.size() + 2U) / 3U) * 4U);
    std::size_t i = 0;
    while (i + 3U <= bytes.size()) {
        const std::uint32_t triple =
            (static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(bytes[i])) << 16U) |
            (static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(bytes[i + 1U])) << 8U) |
            static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(bytes[i + 2U]));
        out.push_back(kAlphabet[(triple >> 18U) & 0x3FU]);
        out.push_back(kAlphabet[(triple >> 12U) & 0x3FU]);
        out.push_back(kAlphabet[(triple >> 6U) & 0x3FU]);
        out.push_back(kAlphabet[triple & 0x3FU]);
        i += 3U;
    }
    const std::size_t rem = bytes.size() - i;
    if (rem == 1U) {
        const std::uint32_t triple =
            static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(bytes[i])) << 16U;
        out.push_back(kAlphabet[(triple >> 18U) & 0x3FU]);
        out.push_back(kAlphabet[(triple >> 12U) & 0x3FU]);
        out.push_back('=');
        out.push_back('=');
    } else if (rem == 2U) {
        const std::uint32_t triple =
            (static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(bytes[i])) << 16U) |
            (static_cast<std::uint32_t>(std::to_integer<std::uint8_t>(bytes[i + 1U])) << 8U);
        out.push_back(kAlphabet[(triple >> 18U) & 0x3FU]);
        out.push_back(kAlphabet[(triple >> 12U) & 0x3FU]);
        out.push_back(kAlphabet[(triple >> 6U) & 0x3FU]);
        out.push_back('=');
    }
    return out;
}

Result<PeerRecord> resolveLanQueryPeer(const PersistedSyncState& state,
                                       const std::string& requestedPeerNodeId) {
    if (!requestedPeerNodeId.empty()) {
        const auto it = state.peers.find(requestedPeerNodeId);
        if (it == state.peers.end()) {
            return Error{ErrorCode::NotFound, "requested peer is not enrolled"};
        }
        const auto& peer = it->second;
        if (peer.revoked) {
            return Error{ErrorCode::Unauthorized, "requested peer is revoked"};
        }
        if (peer.host.empty() || peer.port == 0 || peer.publicKeyPem.empty()) {
            return Error{ErrorCode::InvalidState,
                         "requested peer has no LAN endpoint or public key"};
        }
        return peer;
    }
    std::vector<std::string> ids;
    ids.reserve(state.peers.size());
    for (const auto& [id, peer] : state.peers) {
        if (!peer.revoked && !peer.host.empty() && peer.port > 0 && !peer.publicKeyPem.empty()) {
            ids.push_back(id);
        }
    }
    if (ids.empty()) {
        return Error{ErrorCode::NotFound, "no active LAN peer available for remote query"};
    }
    std::sort(ids.begin(), ids.end());
    return state.peers.at(ids.front());
}

Result<void> writeControlJsonFrame(yams::daemon::p2p::P2pConnection& connection,
                                   const nlohmann::json& payload,
                                   std::chrono::milliseconds timeout) {
    const std::string text = payload.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
    return connection.writeFrame(
        std::span<const std::byte>(reinterpret_cast<const std::byte*>(text.data()), text.size()),
        timeout, yams::daemon::p2p::kP2pMaxControlFrameBytes);
}

Result<nlohmann::json> readControlJsonFrame(yams::daemon::p2p::P2pConnection& connection,
                                            std::chrono::milliseconds timeout) {
    auto frame = connection.readFrame(timeout, yams::daemon::p2p::kP2pMaxControlFrameBytes);
    if (!frame) {
        return frame.error();
    }
    const std::string_view text(reinterpret_cast<const char*>(frame.value().data()),
                                frame.value().size());
    auto parsed = nlohmann::json::parse(text, nullptr, false);
    if (parsed.is_discarded() || !parsed.is_object()) {
        return Error{ErrorCode::SerializationError, "invalid JSON in P2P query response"};
    }
    return parsed;
}

Result<yams::daemon::p2p::P2pConnection> connectQuerySession(const PersistedSyncState& state,
                                                             const PeerRecord& peer,
                                                             std::chrono::milliseconds timeout) {
    auto pinRes = computeSpkiPinFromPublicKeyPem(peer.publicKeyPem);
    if (!pinRes) {
        return pinRes.error();
    }
    auto identityRes = yams::daemon::p2p::TlsIdentity::fromPrivateKeyPem(state.localNodeId,
                                                                         state.localPrivateKeyPem);
    if (!identityRes) {
        return identityRes.error();
    }
    const auto sessionTimeout =
        std::chrono::milliseconds(std::max<std::int64_t>(timeout.count(), kMinSessionTimeoutMs));
    auto connRes = yams::daemon::p2p::p2pConnect(yams::daemon::p2p::P2pClientOptions{
        .host = peer.host,
        .port = peer.port,
        .identity = std::move(identityRes.value()),
        .expectedPeerPin = pinRes.value(),
        .allowUnpinnedPeer = false,
        .connectTimeout = timeout,
        .handshakeTimeout = timeout,
        .sessionTimeout = sessionTimeout,
    });
    if (!connRes) {
        return connRes.error();
    }
    auto conn = std::move(connRes.value());
    const std::string peerCorpus = peer.corpusId.empty() ? state.corpusId : peer.corpusId;
    const std::uint64_t peerEpoch = peer.epoch > 0 ? peer.epoch : state.epoch;
    nlohmann::json hello{
        {"type", "hello"},
        {"mode", "query"},
        {"protocol", yams::daemon::p2p::kP2pProtocolVersion},
        {"schema_version", yams::daemon::p2p::kP2pEnvelopeSchemaVersion},
        {"node_id", state.localNodeId},
        {"corpus_id", peerCorpus},
        {"corpus_epoch", peerEpoch},
        {"max_writer_advance", yams::daemon::p2p::kMaxP2pWriterAdvance},
        {"max_writer_window_bytes", yams::daemon::p2p::kMaxP2pWriterWindowBytes},
    };
    if (auto written = writeControlJsonFrame(conn, hello, timeout); !written) {
        conn.close();
        return written.error();
    }
    auto ackRes = readControlJsonFrame(conn, timeout);
    if (!ackRes) {
        conn.close();
        return ackRes.error();
    }
    const auto& ack = ackRes.value();
    if (!ack.is_object()) {
        conn.close();
        return Error{ErrorCode::ValidationError, "invalid P2P query handshake response"};
    }
    const auto readAckString = [&](const char* key, std::string& out) -> bool {
        const auto it = ack.find(key);
        if (it == ack.end() || !it->is_string()) {
            return false;
        }
        out = it->get<std::string>();
        return true;
    };
    std::string ackType;
    if (!readAckString("type", ackType) || ackType != "hello_ack") {
        conn.close();
        return Error{ErrorCode::ValidationError, "unexpected P2P query handshake response"};
    }
    const auto acceptedIt = ack.find("accepted");
    if (acceptedIt == ack.end() || !acceptedIt->is_boolean()) {
        conn.close();
        return Error{ErrorCode::ValidationError, "P2P query handshake acceptance must be boolean"};
    }
    if (!acceptedIt->get<bool>()) {
        conn.close();
        std::string reason = "P2P query handshake rejected";
        const auto errorIt = ack.find("error");
        const auto reasonIt = ack.find("reason");
        if (errorIt != ack.end() && errorIt->is_string()) {
            reason = errorIt->get<std::string>();
        } else if (reasonIt != ack.end() && reasonIt->is_string()) {
            reason = reasonIt->get<std::string>();
        }
        const bool unsupported = reason.find("not configured") != std::string::npos ||
                                 reason.find("not supported") != std::string::npos;
        return Error{unsupported ? ErrorCode::NotSupported : ErrorCode::Unauthorized, reason};
    }
    std::string ackMode;
    if (!readAckString("mode", ackMode) || ackMode != "query") {
        conn.close();
        return Error{ErrorCode::NotSupported, "peer does not support query mode"};
    }
    std::string ackNodeId;
    if (!readAckString("node_id", ackNodeId) || conn.peerCertCn() != peer.nodeId ||
        ackNodeId != peer.nodeId) {
        conn.close();
        return Error{ErrorCode::Unauthorized, "P2P query peer identity mismatch"};
    }
    if (const auto protocolIt = ack.find("protocol"); protocolIt != ack.end()) {
        if (!protocolIt->is_number_unsigned() ||
            protocolIt->get<std::uint32_t>() != yams::daemon::p2p::kP2pProtocolVersion) {
            conn.close();
            return Error{ErrorCode::NotSupported, "P2P query protocol version mismatch"};
        }
    }
    if (const auto schemaIt = ack.find("schema_version"); schemaIt != ack.end()) {
        if (!schemaIt->is_number_unsigned() ||
            schemaIt->get<std::uint32_t>() != yams::daemon::p2p::kP2pEnvelopeSchemaVersion) {
            conn.close();
            return Error{ErrorCode::NotSupported, "P2P query schema version mismatch"};
        }
    }
    if (const auto corpusIt = ack.find("corpus_id"); corpusIt != ack.end()) {
        if (!corpusIt->is_string()) {
            conn.close();
            return Error{ErrorCode::ValidationError, "P2P query corpus id must be a string"};
        }
        if (corpusIt->get<std::string>() != peerCorpus) {
            conn.close();
            return Error{ErrorCode::Unauthorized, "P2P query corpus mismatch"};
        }
    }
    if (const auto epochIt = ack.find("corpus_epoch"); epochIt != ack.end()) {
        if (!epochIt->is_number_unsigned()) {
            conn.close();
            return Error{ErrorCode::ValidationError, "P2P query corpus epoch must be unsigned"};
        }
        if (epochIt->get<std::uint64_t>() != peerEpoch) {
            conn.close();
            return Error{ErrorCode::Unauthorized, "P2P query corpus epoch mismatch"};
        }
    }
    return conn;
}

bool hasForeignCorpusProvenance(
    const std::unordered_map<std::string, metadata::MetadataValue>& meta,
    std::string_view targetCorpusId) {
    if (targetCorpusId.empty()) {
        return false;
    }
    for (const char* key : {"sync:corpus_id", "corpus_id", "source_corpus"}) {
        const auto it = meta.find(key);
        if (it == meta.end()) {
            continue;
        }
        const std::string& provenance = it->second.asString();
        if (!provenance.empty() && provenance != targetCorpusId) {
            return true;
        }
    }
    return false;
}

Result<std::size_t> publishLocalDocumentsToService(api::IContentStore& contentStore,
                                                   metadata::MetadataRepository& metadataRepo,
                                                   memory_sync::MemorySyncService& syncService,
                                                   std::string_view targetCorpusId) {
    memory_sync::ContentBlobSyncAdapter contentAdapter{contentStore, syncService};
    metadata::MetadataSyncAdapter metadataAdapter{metadataRepo, syncService};
    const std::uint64_t publishLimit = syncService.maxPublishValueBytes();

    std::size_t publishedDocs = 0;
    std::int64_t lastDocId = 0;
    while (true) {
        metadata::DocumentQueryOptions queryOpts;
        queryOpts.idGreaterThan = lastDocId;
        queryOpts.orderByIdAsc = true;
        queryOpts.limit = static_cast<int>(kMaxOutboundPublishDocsPerCycle);
        auto docsRes = metadataRepo.queryDocuments(queryOpts);
        if (!docsRes) {
            return docsRes.error();
        }
        if (docsRes.value().empty()) {
            break;
        }

        for (const auto& doc : docsRes.value()) {
            if (doc.id > lastDocId) {
                lastDocId = doc.id;
            }
            if (!memory_sync::isSha256Digest(doc.sha256Hash)) {
                continue;
            }
            if (doc.fileSize > 0 && static_cast<std::uint64_t>(doc.fileSize) > publishLimit) {
                continue;
            }

            auto metaRes = metadataRepo.getAllMetadata(doc.id);
            if (!metaRes) {
                return metaRes.error();
            }
            if (hasForeignCorpusProvenance(metaRes.value(), targetCorpusId)) {
                continue;
            }

            const std::string docKey = "document/" + doc.sha256Hash;
            const bool alreadyPublished = syncService.readCommitted(docKey).has_value();

            auto blobRes = contentAdapter.publishExisting(doc.sha256Hash);
            if (!blobRes) {
                // Skip missing/corrupt individual blobs rather than aborting the whole sync pass.
                if (blobRes.error().code == ErrorCode::NotFound ||
                    blobRes.error().code == ErrorCode::ChunkNotFound ||
                    blobRes.error().code == ErrorCode::HashMismatch ||
                    blobRes.error().code == ErrorCode::InvalidData ||
                    blobRes.error().code == ErrorCode::InvalidArgument) {
                    continue;
                }
                return blobRes.error();
            }

            std::vector<std::pair<std::string, metadata::MetadataValue>> tags;
            tags.reserve(metaRes.value().size());
            for (const auto& [k, v] : metaRes.value()) {
                tags.emplace_back(k, v);
            }

            if (metadata::MetadataSyncAdapter::serializedRecordBytes(doc, tags) > publishLimit) {
                continue;
            }
            auto docPub = metadataAdapter.publish(doc, tags);
            if (!docPub) {
                if (docPub.error().code == ErrorCode::InvalidArgument ||
                    docPub.error().code == ErrorCode::InvalidData) {
                    continue;
                }
                return docPub.error();
            }

            if (!alreadyPublished || blobRes.value()) {
                ++publishedDocs;
            }
        }

        if (docsRes.value().size() < kMaxOutboundPublishDocsPerCycle) {
            break;
        }
    }
    return publishedDocs;
}

Result<std::size_t> materializeServiceToLocal(api::IContentStore& contentStore,
                                              metadata::MetadataRepository& metadataRepo,
                                              memory_sync::MemorySyncService& syncService,
                                              std::string_view sourceCorpusId) {
    // Quarantine boundary: MemorySyncLoop excludes records from quarantined, revoked, or
    // unauthorized writers before they ever enter the committed winner snapshot (`AdapterView`).
    // Both adapters below only read committed winners, so quarantined writers' records are never
    // materialized into local ContentStore or MetadataRepository.
    memory_sync::ContentBlobSyncAdapter contentAdapter{contentStore, syncService};
    auto blobPass = contentAdapter.applyCommitted();
    if (!blobPass) {
        return blobPass.error();
    }
    if (blobPass.value().failure) {
        return *blobPass.value().failure;
    }

    auto contentExistsCb = [&contentStore](std::string_view hash) -> Result<bool> {
        return contentStore.exists(std::string(hash));
    };
    const std::string provenanceCorpus(sourceCorpusId);
    auto postIngestCb = [&contentStore, &metadataRepo,
                         provenanceCorpus](const metadata::DocumentInfo& doc) {
        auto storedDoc = metadataRepo.getDocumentByHash(doc.sha256Hash);
        if (!storedDoc || !storedDoc.value().has_value()) {
            return;
        }
        if (!provenanceCorpus.empty()) {
            auto existingProvenance =
                metadataRepo.getMetadata(storedDoc.value()->id, "sync:corpus_id");
            if (existingProvenance && !existingProvenance.value().has_value()) {
                (void)metadataRepo.setMetadata(storedDoc.value()->id, "sync:corpus_id",
                                               metadata::MetadataValue(provenanceCorpus));
            }
        }
        auto bytesRes = contentStore.retrieveBytes(doc.sha256Hash);
        if (!bytesRes || !isTextLikeForFts(doc.mimeType, bytesRes.value())) {
            return;
        }
        const auto& bytes = bytesRes.value();
        std::string text(reinterpret_cast<const char*>(bytes.data()), bytes.size());
        const std::string title =
            !storedDoc.value()->fileName.empty() ? storedDoc.value()->fileName : doc.filePath;
        const std::string mimeType =
            !storedDoc.value()->mimeType.empty() ? storedDoc.value()->mimeType : "text/plain";
        (void)metadataRepo.indexDocumentContent(storedDoc.value()->id, title, text, mimeType);
    };

    metadata::MetadataSyncAdapter metadataAdapter{
        metadataRepo, syncService, std::move(contentExistsCb), std::move(postIngestCb)};
    auto metaApplied = metadataAdapter.apply();
    if (!metaApplied) {
        return metaApplied.error();
    }
    return metaApplied.value();
}

} // namespace

MobileSyncStore::MobileSyncStore(std::filesystem::path dataDir,
                                 std::shared_ptr<api::IContentStore> contentStore,
                                 std::shared_ptr<metadata::MetadataRepository> metadataRepo)
    : dataDir_(std::move(dataDir)), statePath_(dataDir_ / "sync_state.json"),
      contentStore_(std::move(contentStore)), metadataRepo_(std::move(metadataRepo)) {}

void MobileSyncStore::setStorage(std::shared_ptr<api::IContentStore> contentStore,
                                 std::shared_ptr<metadata::MetadataRepository> metadataRepo) {
    std::lock_guard<std::mutex> lock(mutex_);
    contentStore_ = std::move(contentStore);
    metadataRepo_ = std::move(metadataRepo);
}

Result<std::string> MobileSyncStore::statusJson() {
    std::lock_guard<std::mutex> lock(mutex_);
    auto stateRes = loadOrInitState(statePath_);
    if (!stateRes) {
        return stateRes.error();
    }
    const auto& state = stateRes.value();

    nlohmann::json peersArr = nlohmann::json::array();
    std::vector<std::string> peerIds;
    peerIds.reserve(state.peers.size());
    for (const auto& [id, _] : state.peers) {
        peerIds.push_back(id);
    }
    std::sort(peerIds.begin(), peerIds.end());
    for (const auto& id : peerIds) {
        peersArr.push_back(peerToJson(state.peers.at(id)));
    }

    nlohmann::json out{
        {"protocolVersion", state.protocolVersion},
        {"corpusId", state.corpusId},
        {"localNodeId", state.localNodeId},
        {"localRole", state.localRole},
        {"onDeviceOnly", state.onDeviceOnly},
        {"peers", std::move(peersArr)},
        {"pendingDeltas", state.pendingDeltas},
        {"lastSyncUnixSec", state.lastSyncUnixSec},
        {"lastError", state.lastError},
        {"lastErrorStage", state.lastErrorStage},
    };
    return out.dump();
}

Result<std::string> MobileSyncStore::generateInviteJson(std::string_view requestJson) {
    auto reqRes = parseRequestObject(requestJson);
    if (!reqRes) {
        return reqRes.error();
    }
    const auto& req = reqRes.value();

    if (!req.contains("host") || !req["host"].is_string()) {
        return Error{ErrorCode::InvalidArgument, "host is required and must be a string"};
    }
    const std::string host = req["host"].get<std::string>();
    if (!isValidHost(host)) {
        return Error{ErrorCode::InvalidArgument, "host is empty or contains invalid characters"};
    }

    std::uint16_t port = kDefaultPort;
    if (req.contains("port")) {
        if (!req["port"].is_number_unsigned()) {
            return Error{ErrorCode::InvalidArgument, "port must be a positive integer"};
        }
        const auto portVal = req["port"].get<std::uint64_t>();
        if (portVal == 0 || portVal > 65535U) {
            return Error{ErrorCode::InvalidArgument, "port must be between 1 and 65535"};
        }
        port = static_cast<std::uint16_t>(portVal);
    }

    yams::memory_sync::SyncRole syncRole = yams::memory_sync::SyncRole::Writer;
    if (req.contains("role")) {
        if (!req["role"].is_string()) {
            return Error{ErrorCode::InvalidArgument, "role must be a string"};
        }
        const auto parsedRole =
            yams::memory_sync::parseSyncRole(req["role"].get_ref<const std::string&>());
        if (!parsedRole.has_value()) {
            return Error{ErrorCode::InvalidArgument, "role must be 'writer' or 'reader'"};
        }
        syncRole = *parsedRole;
    }
    const std::string role(yams::memory_sync::syncRoleToString(syncRole));

    std::int64_t ttlSec = kDefaultInviteTtlSec;
    if (req.contains("ttlSec")) {
        if (!req["ttlSec"].is_number_integer()) {
            return Error{ErrorCode::InvalidArgument, "ttlSec must be an integer"};
        }
        ttlSec = req["ttlSec"].get<std::int64_t>();
        if (ttlSec <= 0 || ttlSec > kMaxInviteTtlSec) {
            return Error{ErrorCode::InvalidArgument, "ttlSec must be positive and within 30 days"};
        }
    }

    std::string mailboxUrl;
    if (req.contains("mailboxUrl")) {
        if (!req["mailboxUrl"].is_string()) {
            return Error{ErrorCode::InvalidArgument, "mailboxUrl must be a string"};
        }
        mailboxUrl = req["mailboxUrl"].get<std::string>();
    }

    std::lock_guard<std::mutex> lock(mutex_);
    auto stateRes = loadOrInitState(statePath_);
    if (!stateRes) {
        return stateRes.error();
    }
    auto state = std::move(stateRes).value();

    std::string corpusId = state.corpusId;
    if (req.contains("corpusId")) {
        if (!req["corpusId"].is_string()) {
            return Error{ErrorCode::InvalidArgument, "corpusId must be a string"};
        }
        corpusId = req["corpusId"].get<std::string>();
        if (!isValidIdentifier(corpusId)) {
            return Error{ErrorCode::InvalidArgument, "corpusId is invalid"};
        }
    }

    std::uint64_t epoch = state.epoch;
    if (req.contains("epoch")) {
        if (!req["epoch"].is_number_unsigned()) {
            return Error{ErrorCode::InvalidArgument, "epoch must be a positive integer"};
        }
        epoch = req["epoch"].get<std::uint64_t>();
        if (epoch == 0) {
            return Error{ErrorCode::InvalidArgument, "epoch must be positive"};
        }
    }

    auto nonceBytesRes = generateRandomBytes16();
    if (!nonceBytesRes) {
        return nonceBytesRes.error();
    }
    const auto nonceBytes = nonceBytesRes.value();
    const std::string nonceHex = yams::crypto::hexEncode(nonceBytes);
    const std::int64_t now = nowUnixSec();
    const std::int64_t expiresAtUnixSec = now + ttlSec;

    yams::memory_sync::SyncInviteToken inviteToken;
    inviteToken.version = yams::memory_sync::SyncInviteToken::kCurrentVersion;
    inviteToken.corpusId = corpusId;
    inviteToken.epoch = epoch;
    inviteToken.role = syncRole;
    inviteToken.inviterNodeId = state.localNodeId;
    inviteToken.inviterPubKey = state.localPublicKeyPem;
    inviteToken.expiresAtUnixSec = expiresAtUnixSec;
    inviteToken.nonce = nonceBytes;

    auto sigHexRes =
        yams::crypto::signEd25519Hex(state.localPrivateKeyPem, inviteToken.canonicalPayload());
    if (!sigHexRes) {
        return sigHexRes.error();
    }
    inviteToken.signatureHex = std::move(sigHexRes).value();

    auto tokenStrRes = inviteToken.toTokenString();
    if (!tokenStrRes) {
        return tokenStrRes.error();
    }
    const std::string token = std::move(tokenStrRes).value();

    yams::memory_sync::PairingUri pairingUri;
    pairingUri.host = host;
    pairingUri.port = port;
    pairingUri.ring = corpusId;
    pairingUri.epoch = epoch;
    pairingUri.nodeId = state.localNodeId;
    pairingUri.token = token;
    pairingUri.role = syncRole;
    pairingUri.mailboxUrl = mailboxUrl;

    auto uriRes = yams::memory_sync::formatPairingUri(pairingUri);
    if (!uriRes) {
        return uriRes.error();
    }
    const std::string uri = std::move(uriRes).value();

    pruneExpiredInvites(state, now);
    state.issuedInvites[nonceHex] = IssuedInviteRecord{
        .nonceHex = nonceHex,
        .corpusId = corpusId,
        .epoch = epoch,
        .role = role,
        .expiresAtUnixSec = expiresAtUnixSec,
        .used = false,
    };
    if (state.corpusId == "default" || state.corpusId.empty()) {
        state.corpusId = corpusId;
        state.epoch = epoch;
    }

    if (auto saved = saveState(statePath_, state); !saved) {
        return saved.error();
    }

    nlohmann::json out{
        {"uri", uri},           {"token", token},
        {"nonceHex", nonceHex}, {"expiresAtUnixSec", expiresAtUnixSec},
        {"role", role},         {"corpusId", corpusId},
        {"epoch", epoch},
    };
    return out.dump();
}

Result<std::string> MobileSyncStore::acceptInviteJson(std::string_view requestJson) {
    auto reqRes = parseRequestObject(requestJson);
    if (!reqRes) {
        return reqRes.error();
    }
    const auto& req = reqRes.value();

    if (!req.contains("uri") || !req["uri"].is_string() ||
        req["uri"].get_ref<const std::string&>().empty()) {
        return Error{ErrorCode::InvalidArgument, "uri is required and must be a non-empty string"};
    }
    const std::string uri = req["uri"].get<std::string>();

    std::optional<bool> confirmOpt;
    if (req.contains("confirm")) {
        if (!req["confirm"].is_boolean()) {
            return Error{ErrorCode::InvalidArgument, "confirm must be a boolean"};
        }
        confirmOpt = req["confirm"].get<bool>();
    }

    std::optional<std::string> confirmedSasOpt;
    if (req.contains("confirmedSas")) {
        if (!req["confirmedSas"].is_string()) {
            return Error{ErrorCode::InvalidArgument, "confirmedSas must be a string"};
        }
        confirmedSasOpt = req["confirmedSas"].get<std::string>();
    }

    auto parsedUriRes = yams::memory_sync::parsePairingUri(uri);
    if (!parsedUriRes) {
        return parsedUriRes.error();
    }
    const auto& parsedUri = parsedUriRes.value();
    if (parsedUri.token.empty()) {
        return Error{ErrorCode::InvalidArgument, "invite URI is missing required tok parameter"};
    }

    auto tokenRes = yams::memory_sync::SyncInviteToken::fromTokenString(parsedUri.token);
    if (!tokenRes) {
        return tokenRes.error();
    }
    const auto& token = tokenRes.value();

    if (token.corpusId != parsedUri.ring || token.epoch != parsedUri.epoch ||
        token.role != parsedUri.role || token.inviterNodeId != parsedUri.nodeId) {
        return Error{ErrorCode::InvalidArgument,
                     "invite token payload does not match URI parameters"};
    }
    if (!token.verifySignature()) {
        return Error{ErrorCode::InvalidArgument,
                     "invite token Ed25519 signature verification failed"};
    }

    const std::int64_t now = nowUnixSec();
    if (token.isExpired(now)) {
        return Error{ErrorCode::InvalidArgument, "invite URI has expired"};
    }

    std::lock_guard<std::mutex> lock(mutex_);
    auto stateRes = loadOrInitState(statePath_);
    if (!stateRes) {
        return stateRes.error();
    }
    auto state = std::move(stateRes).value();

    auto sasRes = yams::memory_sync::deriveConfirmationCode(token, state.localPublicKeyPem);
    if (!sasRes) {
        return sasRes.error();
    }
    const std::string& sasCode = sasRes.value();
    const std::string nonceHex = yams::crypto::hexEncode(token.nonce);
    const std::string roleStr(yams::memory_sync::syncRoleToString(token.role));

    const bool shouldConfirm = confirmOpt.has_value() ? *confirmOpt : confirmedSasOpt.has_value();

    bool enrolled = false;
    if (shouldConfirm) {
        if (!confirmedSasOpt.has_value() ||
            !yams::crypto::constantTimeEqual(*confirmedSasOpt, sasCode)) {
            return Error{ErrorCode::InvalidArgument,
                         "matching confirmedSas is required to enroll peer"};
        }
        // Per-device single-use replay check; cross-device single-use enforcement requires
        // validating the nonce against the inviter's InviteRegistry during handshake.
        if (state.usedNonces.contains(nonceHex)) {
            return Error{ErrorCode::InvalidArgument, "invite nonce has already been used"};
        }
        if (auto it = state.issuedInvites.find(nonceHex);
            it != state.issuedInvites.end() && it->second.used) {
            return Error{ErrorCode::InvalidArgument, "invite nonce has already been consumed"};
        }

        PeerRecord peer;
        peer.nodeId = token.inviterNodeId;
        peer.publicKeyPem = token.inviterPubKey;
        peer.role = roleStr;
        peer.host = parsedUri.host;
        peer.port = parsedUri.port;
        peer.corpusId = token.corpusId;
        peer.epoch = token.epoch;
        peer.mailboxUrl = parsedUri.mailboxUrl;
        peer.enrolledAtUnixSec = now;
        peer.revoked = false;
        peer.revokedAfterCounter = 0;

        pruneExpiredInvites(state, now);
        state.peers[peer.nodeId] = std::move(peer);
        state.usedNonces.insert(nonceHex);
        if (auto it = state.issuedInvites.find(nonceHex); it != state.issuedInvites.end()) {
            it->second.used = true;
        }
        if (state.corpusId == "default" || state.corpusId.empty() ||
            (state.corpusId == token.corpusId && token.epoch > state.epoch)) {
            state.corpusId = token.corpusId;
            state.epoch = token.epoch;
        }

        if (auto saved = saveState(statePath_, state); !saved) {
            return saved.error();
        }
        enrolled = true;
    }

    nlohmann::json out{
        {"enrolled", enrolled}, {"peerNodeId", token.inviterNodeId}, {"role", roleStr},
        {"sasCode", sasCode},   {"corpusId", token.corpusId},        {"epoch", token.epoch},
    };
    return out.dump();
}

Result<std::string> MobileSyncStore::revokePeerJson(std::string_view requestJson) {
    auto reqRes = parseRequestObject(requestJson);
    if (!reqRes) {
        return reqRes.error();
    }
    const auto& req = reqRes.value();

    if (!req.contains("nodeId") || !req["nodeId"].is_string() ||
        req["nodeId"].get_ref<const std::string&>().empty()) {
        return Error{ErrorCode::InvalidArgument,
                     "nodeId is required and must be a non-empty string"};
    }
    const std::string nodeId = req["nodeId"].get<std::string>();

    std::uint64_t revokedAfterCounter = 0;
    if (req.contains("revokedAfterCounter")) {
        if (!req["revokedAfterCounter"].is_number_unsigned()) {
            return Error{ErrorCode::InvalidArgument,
                         "revokedAfterCounter must be a non-negative integer"};
        }
        revokedAfterCounter = req["revokedAfterCounter"].get<std::uint64_t>();
    }

    std::lock_guard<std::mutex> lock(mutex_);
    auto stateRes = loadOrInitState(statePath_);
    if (!stateRes) {
        return stateRes.error();
    }
    auto state = std::move(stateRes).value();

    auto it = state.peers.find(nodeId);
    if (it == state.peers.end()) {
        return Error{ErrorCode::NotFound, "peer not found: " + nodeId};
    }

    if (it->second.revoked) {
        it->second.revokedAfterCounter =
            std::min(it->second.revokedAfterCounter, revokedAfterCounter);
    } else {
        it->second.revoked = true;
        it->second.revokedAfterCounter = revokedAfterCounter;
    }

    if (auto saved = saveState(statePath_, state); !saved) {
        return saved.error();
    }

    nlohmann::json out{
        {"revoked", true},
        {"nodeId", nodeId},
        {"revokedAfterCounter", it->second.revokedAfterCounter},
    };
    return out.dump();
}

Result<std::string> MobileSyncStore::triggerJson(std::string_view requestJson) {
    auto reqRes = parseRequestObject(requestJson);
    if (!reqRes) {
        return reqRes.error();
    }
    const auto& req = reqRes.value();

    std::string mode = "auto";
    if (req.contains("mode")) {
        if (!req["mode"].is_string()) {
            return Error{ErrorCode::InvalidArgument, "mode must be a string"};
        }
        mode = req["mode"].get<std::string>();
        if (mode != "auto" && mode != "lan" && mode != "mailbox") {
            return Error{ErrorCode::InvalidArgument, "mode must be 'auto', 'lan', or 'mailbox'"};
        }
    }

    bool dryRun = false;
    if (req.contains("dryRun")) {
        if (!req["dryRun"].is_boolean()) {
            return Error{ErrorCode::InvalidArgument, "dryRun must be a boolean"};
        }
        dryRun = req["dryRun"].get<bool>();
    }

    bool onDeviceOnlyReq = false;
    for (const char* key : {"on_device_only", "onDeviceOnly"}) {
        if (req.contains(key)) {
            if (!req[key].is_boolean()) {
                return Error{ErrorCode::InvalidArgument, std::string(key) + " must be a boolean"};
            }
            onDeviceOnlyReq = onDeviceOnlyReq || req[key].get<bool>();
        }
    }

    std::string reqMailboxUrl;
    for (const char* key : {"mailbox_url", "mailboxUrl"}) {
        if (req.contains(key)) {
            if (!req[key].is_string()) {
                return Error{ErrorCode::InvalidArgument, std::string(key) + " must be a string"};
            }
            if (reqMailboxUrl.empty()) {
                reqMailboxUrl = req[key].get<std::string>();
            }
        }
    }

    std::string reqMailboxDir;
    for (const char* key : {"mailbox_dir", "mailboxDir"}) {
        if (req.contains(key)) {
            if (!req[key].is_string()) {
                return Error{ErrorCode::InvalidArgument, std::string(key) + " must be a string"};
            }
            if (reqMailboxDir.empty()) {
                reqMailboxDir = req[key].get<std::string>();
            }
        }
    }

    std::string reqBearerToken;
    for (const char* key : {"bearer_token", "bearerToken"}) {
        if (req.contains(key)) {
            if (!req[key].is_string()) {
                return Error{ErrorCode::InvalidArgument, std::string(key) + " must be a string"};
            }
            if (reqBearerToken.empty()) {
                reqBearerToken = req[key].get<std::string>();
            }
        }
    }
    yams::crypto::ScopedCleanse cleanseBearerToken(reqBearerToken);

    std::int64_t timeoutMs = kDefaultSyncTimeoutMs;
    for (const char* key : {"timeout_ms", "timeoutMs"}) {
        if (req.contains(key)) {
            if (!req[key].is_number_integer()) {
                return Error{ErrorCode::InvalidArgument, std::string(key) + " must be an integer"};
            }
            timeoutMs =
                std::clamp(req[key].get<std::int64_t>(), kMinSyncTimeoutMs, kMaxSyncTimeoutMs);
        }
    }

    // Load state and storage handles under mutex_ and release before performing any I/O.
    PersistedSyncState state;
    std::shared_ptr<api::IContentStore> contentStore;
    std::shared_ptr<metadata::MetadataRepository> metadataRepo;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto stateRes = loadOrInitState(statePath_);
        if (!stateRes) {
            return stateRes.error();
        }
        state = std::move(stateRes).value();
        contentStore = contentStore_;
        metadataRepo = metadataRepo_;
    }

    const std::int64_t startedAtUnixSec = nowUnixSec();
    if (state.onDeviceOnly || onDeviceOnlyReq) {
        nlohmann::json out{
            {"triggered", false},
            {"dryRun", dryRun},
            {"mode", mode},
            {"reason", "on_device_only"},
            {"syncedAtUnixSec", startedAtUnixSec},
            {"last_sync_unix_sec", state.lastSyncUnixSec},
        };
        return out.dump();
    }

    std::uint64_t peerCount = 0;
    std::vector<PeerRecord> activePeers;
    activePeers.reserve(state.peers.size());
    for (const auto& [_, peer] : state.peers) {
        if (peer.revoked) {
            continue;
        }
        activePeers.push_back(peer);
        if (mode == "mailbox") {
            if (!peer.mailboxUrl.empty()) {
                ++peerCount;
            }
        } else if (mode == "lan") {
            if (!peer.host.empty() && peer.port > 0) {
                ++peerCount;
            }
        } else {
            ++peerCount;
        }
    }
    std::sort(activePeers.begin(), activePeers.end(),
              [](const PeerRecord& a, const PeerRecord& b) { return a.nodeId < b.nodeId; });

    if (dryRun) {
        nlohmann::json out{
            {"triggered", false},
            {"dryRun", true},
            {"mode", mode},
            {"peerCount", peerCount},
            {"syncedAtUnixSec", startedAtUnixSec},
            {"last_sync_unix_sec", state.lastSyncUnixSec},
        };
        return out.dump();
    }

    const std::string primaryCorpusId = state.corpusId.empty() ? "default" : state.corpusId;
    const std::uint64_t primaryEpoch = state.epoch > 0 ? state.epoch : 1U;
    const auto localRole = yams::memory_sync::parseSyncRole(state.localRole)
                               .value_or(yams::memory_sync::SyncRole::Writer);

    struct MailboxTarget {
        std::optional<std::filesystem::path> dirPath;
        std::string httpUrl;
        std::string corpusId;
        std::uint64_t epoch{1};
    };

    // Resolve mailbox target(s): explicit request overrides peer metadata; otherwise use each
    // mailbox-configured peer's own (corpusId, epoch).
    std::vector<MailboxTarget> mailboxTargets;
    if (mode == "mailbox" || mode == "auto") {
        if (!reqMailboxDir.empty()) {
            mailboxTargets.push_back(MailboxTarget{
                .dirPath = std::filesystem::path(reqMailboxDir),
                .httpUrl = {},
                .corpusId = primaryCorpusId,
                .epoch = primaryEpoch,
            });
        } else if (!reqMailboxUrl.empty()) {
            if (auto localPath = parseFileMailboxPath(reqMailboxUrl)) {
                mailboxTargets.push_back(MailboxTarget{
                    .dirPath = std::move(localPath),
                    .httpUrl = {},
                    .corpusId = primaryCorpusId,
                    .epoch = primaryEpoch,
                });
            } else if (isHttpUrl(reqMailboxUrl)) {
                mailboxTargets.push_back(MailboxTarget{
                    .dirPath = std::nullopt,
                    .httpUrl = reqMailboxUrl,
                    .corpusId = primaryCorpusId,
                    .epoch = primaryEpoch,
                });
            } else {
                return Error{ErrorCode::InvalidArgument,
                             "mailbox_url must use http://, https://, or file:// scheme"};
            }
        } else {
            for (const auto& peer : activePeers) {
                if (peer.mailboxUrl.empty()) {
                    continue;
                }
                const std::string peerCorpus =
                    peer.corpusId.empty() ? primaryCorpusId : peer.corpusId;
                const std::uint64_t peerEpoch = peer.epoch > 0 ? peer.epoch : primaryEpoch;
                if (auto localPath = parseFileMailboxPath(peer.mailboxUrl)) {
                    mailboxTargets.push_back(MailboxTarget{
                        .dirPath = std::move(localPath),
                        .httpUrl = {},
                        .corpusId = peerCorpus,
                        .epoch = peerEpoch,
                    });
                } else if (isHttpUrl(peer.mailboxUrl)) {
                    mailboxTargets.push_back(MailboxTarget{
                        .dirPath = std::nullopt,
                        .httpUrl = peer.mailboxUrl,
                        .corpusId = peerCorpus,
                        .epoch = peerEpoch,
                    });
                }
            }
        }
    }

    std::vector<PeerRecord> lanPeers;
    if (mode == "lan" || mode == "auto") {
        for (const auto& peer : activePeers) {
            if (!peer.host.empty() && peer.port > 0) {
                lanPeers.push_back(peer);
            }
        }
    }

    const bool hasMailboxTarget = !mailboxTargets.empty();
    if (!hasMailboxTarget && lanPeers.empty()) {
        nlohmann::json out{
            {"triggered", false},
            {"dryRun", false},
            {"mode", mode},
            {"reason", "no_paired_peers"},
            {"peerCount", 0U},
            {"syncedAtUnixSec", startedAtUnixSec},
            {"last_sync_unix_sec", state.lastSyncUnixSec},
        };
        return out.dump();
    }

    auto persistSyncSuccess = [&](std::int64_t syncedAt) -> Result<void> {
        std::lock_guard<std::mutex> lock(mutex_);
        auto freshRes = loadOrInitState(statePath_);
        if (!freshRes) {
            return freshRes.error();
        }
        auto fresh = std::move(freshRes).value();
        fresh.lastSyncUnixSec = syncedAt;
        fresh.lastError.clear();
        fresh.lastErrorStage.clear();
        return saveState(statePath_, fresh);
    };

    auto persistSyncError = [&](std::string_view stage, std::string_view message) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto freshRes = loadOrInitState(statePath_);
        if (!freshRes) {
            return;
        }
        auto fresh = std::move(freshRes).value();
        fresh.lastErrorStage = std::string(stage);
        fresh.lastError = std::string(message);
        (void)saveState(statePath_, fresh);
    };

    auto trustStoreRes = buildRuntimeTrustStore(state);
    if (!trustStoreRes) {
        persistSyncError("trust_init", trustStoreRes.error().message);
        return trustStoreRes.error();
    }
    const auto trustStore = std::move(trustStoreRes).value();

    // 1. Live Mailbox transport (HTTP Bearer or local directory/file://), routed per-peer
    //    (corpusId, epoch) with isolated op-store directories.
    if (hasMailboxTarget) {
        std::size_t syncedMailboxes = 0;
        std::size_t mbPushed = 0;
        std::size_t mbPulled = 0;
        std::size_t mbApplied = 0;
        std::size_t mbReplayed = 0;
        std::size_t mbQuarantined = 0;
        std::size_t mbPublishedDocs = 0;
        std::size_t mbAppliedDocs = 0;
        std::string mbLastError;
        std::string mbLastStage = "mailbox";

        for (const auto& target : mailboxTargets) {
            auto mbWriterAuthRes = buildWriterAuthenticator(state, target.corpusId, target.epoch);
            if (!mbWriterAuthRes) {
                mbLastError = mbWriterAuthRes.error().message;
                mbLastStage = "writer_auth";
                continue;
            }
            const auto mbWriterAuth = std::move(mbWriterAuthRes).value();

            const std::filesystem::path mbStorePath = resolveCorpusSyncStorePath(
                dataDir_, target.corpusId, target.epoch, primaryCorpusId, primaryEpoch);
            {
                std::error_code ec;
                std::filesystem::create_directories(mbStorePath, ec);
                if (ec) {
                    mbLastError = "failed to create mobile sync store directory: " + ec.message();
                    mbLastStage = "store_init";
                    continue;
                }
            }

            // Outbound publish into local op-store before mailbox push.
            if (contentStore && metadataRepo && localRole == yams::memory_sync::SyncRole::Writer) {
                auto pubBackend = std::make_unique<yams::storage::FilesystemBackend>();
                yams::storage::BackendConfig pubCfg;
                pubCfg.type = "filesystem";
                pubCfg.localPath = mbStorePath;
                if (auto init = pubBackend->initialize(pubCfg); init) {
                    yams::memory_sync::MemorySyncConfig syncCfg(
                        state.localNodeId, 5000, target.corpusId, target.epoch, {}, false,
                        mbWriterAuth, target.corpusId + ":" + std::to_string(target.epoch));
                    syncCfg.exclusiveBackend = true;
                    yams::memory_sync::MemorySyncService pubSvc(std::move(pubBackend),
                                                                std::move(syncCfg), {}, false);
                    pubSvc.setRuntimeTrust(trustStore, localRole);
                    if (auto rec = pubSvc.syncFully(); rec) {
                        if (auto pubRes = publishLocalDocumentsToService(
                                *contentStore, *metadataRepo, pubSvc, target.corpusId);
                            pubRes) {
                            mbPublishedDocs += pubRes.value();
                        }
                    }
                }
            }

            bool mailboxOk = false;
            {
                yams::storage::FilesystemBackend localStore;
                yams::storage::BackendConfig localCfg;
                localCfg.type = "filesystem";
                localCfg.localPath = mbStorePath;
                if (auto init = localStore.initialize(localCfg); !init) {
                    mbLastError = init.error().message;
                    mbLastStage = "store_init";
                    continue;
                }

                yams::memory_sync::MemorySyncControl ctrl;
                ctrl.exclusiveBackend = true;
                yams::memory_sync::MemorySyncLoop localLoop(
                    localStore, state.localNodeId, target.corpusId, target.epoch,
                    /*allowLegacyUnbound=*/false, {}, std::move(ctrl), {}, mbWriterAuth,
                    target.corpusId + ":" + std::to_string(target.epoch));
                localLoop.setRuntimeTrust(trustStore, localRole);

                if (auto recovered = localLoop.sync(); !recovered) {
                    mbLastError = recovered.error().message;
                    mbLastStage = "local_recover";
                    continue;
                }

                std::shared_ptr<yams::storage::IStorageBackend> mailboxBackend;
                if (target.dirPath.has_value()) {
                    std::error_code ec;
                    std::filesystem::create_directories(*target.dirPath, ec);
                    if (ec) {
                        mbLastError = "failed to access mailbox directory: " + ec.message();
                        mbLastStage = "mailbox";
                        continue;
                    }
                    auto fsMailbox = std::make_shared<yams::storage::FilesystemBackend>();
                    yams::storage::BackendConfig mbCfg;
                    mbCfg.type = "filesystem";
                    mbCfg.localPath = *target.dirPath;
                    if (auto init = fsMailbox->initialize(mbCfg); !init) {
                        mbLastError = init.error().message;
                        mbLastStage = "mailbox";
                        continue;
                    }
                    mailboxBackend = std::move(fsMailbox);
                } else {
                    yams::storage::MailboxHttpBackend::Config httpCfg;
                    httpCfg.mode = yams::storage::MailboxHttpBackend::Mode::BearerHttp;
                    httpCfg.endpoint = target.httpUrl;
                    httpCfg.secretKey = reqBearerToken;
                    httpCfg.timeoutMs = static_cast<long>(timeoutMs);
                    mailboxBackend =
                        std::make_shared<yams::storage::MailboxHttpBackend>(std::move(httpCfg));
                }

                yams::memory_sync::MailboxBridge bridge(localLoop, std::move(mailboxBackend));
                auto syncRes = bridge.syncOnce();
                if (syncRes) {
                    const auto& stats = syncRes.value();
                    ++syncedMailboxes;
                    mbPushed += stats.push.deltasUploaded;
                    mbPulled += stats.pull.deltasFetched;
                    mbApplied += stats.pull.deltasApplied;
                    mbReplayed += stats.pull.deltasReplayed;
                    mbQuarantined += stats.pull.deltasQuarantined;
                    mailboxOk = true;
                } else {
                    mbLastError = syncRes.error().message;
                    mbLastStage = "mailbox";
                }
            }

            // Inbound materialization after mailbox pull (localLoop released above).
            if (mailboxOk && contentStore && metadataRepo) {
                auto matBackend = std::make_unique<yams::storage::FilesystemBackend>();
                yams::storage::BackendConfig matCfg;
                matCfg.type = "filesystem";
                matCfg.localPath = mbStorePath;
                if (auto init = matBackend->initialize(matCfg); init) {
                    yams::memory_sync::MemorySyncConfig syncCfg(
                        state.localNodeId, 5000, target.corpusId, target.epoch, {}, false,
                        mbWriterAuth, target.corpusId + ":" + std::to_string(target.epoch));
                    syncCfg.exclusiveBackend = true;
                    yams::memory_sync::MemorySyncService matSvc(std::move(matBackend),
                                                                std::move(syncCfg), {}, false);
                    matSvc.setRuntimeTrust(trustStore, localRole);
                    if (auto rec = matSvc.syncFully(); rec) {
                        auto matRes = materializeServiceToLocal(*contentStore, *metadataRepo,
                                                                matSvc, target.corpusId);
                        if (matRes) {
                            mbAppliedDocs += matRes.value();
                        } else {
                            mbLastError = matRes.error().message;
                            mbLastStage = "materialize";
                        }
                    }
                }
            }
        }

        if (syncedMailboxes > 0) {
            const std::int64_t syncedAt = nowUnixSec();
            if (auto saved = persistSyncSuccess(syncedAt); !saved) {
                return saved.error();
            }
            nlohmann::json out{
                {"triggered", true},
                {"dryRun", false},
                {"mode", mode},
                {"transport", "mailbox"},
                {"reachable", true},
                {"pushed_deltas", mbPushed},
                {"pulled_deltas", mbPulled},
                {"applied_deltas", mbApplied},
                {"replayed_deltas", mbReplayed},
                {"quarantined_deltas", mbQuarantined},
                {"publishedDocs", mbPublishedDocs},
                {"appliedDocs", mbAppliedDocs},
                {"syncedAtUnixSec", syncedAt},
                {"last_sync_unix_sec", syncedAt},
            };
            return out.dump();
        }

        if (mode == "mailbox" || lanPeers.empty()) {
            persistSyncError(mbLastStage, mbLastError);
            nlohmann::json out{
                {"triggered", false},
                {"dryRun", false},
                {"mode", mode},
                {"transport", "mailbox"},
                {"reachable", false},
                {"reason", "mailbox_unreachable"},
                {"stage", mbLastStage},
                {"error", mbLastError},
                {"syncedAtUnixSec", nowUnixSec()},
                {"last_sync_unix_sec", state.lastSyncUnixSec},
            };
            return out.dump();
        }
    }

    // 2. Live LAN client-only transport (short-lived EmbeddedSyncClient per (corpusId, epoch)
    //    group, never listens).
    std::map<std::pair<std::string, std::uint64_t>, std::vector<PeerRecord>> lanGroups;
    for (const auto& peer : lanPeers) {
        const std::string peerCorpus = peer.corpusId.empty() ? primaryCorpusId : peer.corpusId;
        const std::uint64_t peerEpoch = peer.epoch > 0 ? peer.epoch : primaryEpoch;
        lanGroups[{peerCorpus, peerEpoch}].push_back(peer);
    }

    std::size_t connectedPeers = 0;
    std::size_t pushedDeltas = 0;
    std::size_t pulledDeltas = 0;
    std::size_t appliedDeltas = 0;
    std::size_t publishedDocs = 0;
    std::size_t appliedDocs = 0;
    std::string lastError;
    std::string lastStage = "lan_sync";

    for (const auto& [corpusKey, groupPeers] : lanGroups) {
        const auto& [groupCorpusId, groupEpoch] = corpusKey;
        auto groupWriterAuthRes = buildWriterAuthenticator(state, groupCorpusId, groupEpoch);
        if (!groupWriterAuthRes) {
            lastError = groupWriterAuthRes.error().message;
            lastStage = "writer_auth";
            continue;
        }
        const auto groupWriterAuth = std::move(groupWriterAuthRes).value();

        const std::filesystem::path groupSyncStorePath = resolveCorpusSyncStorePath(
            dataDir_, groupCorpusId, groupEpoch, primaryCorpusId, primaryEpoch);
        {
            std::error_code ec;
            std::filesystem::create_directories(groupSyncStorePath, ec);
            if (ec) {
                lastError = "failed to create mobile sync store directory: " + ec.message();
                lastStage = "store_init";
                continue;
            }
        }

        yams::daemon::p2p::EmbeddedSyncClientOptions clientOpts;
        clientOpts.nodeId = state.localNodeId;
        clientOpts.corpusId = groupCorpusId;
        clientOpts.corpusEpoch = groupEpoch;
        clientOpts.privateKeyPem = state.localPrivateKeyPem;
        clientOpts.databasePath = dataDir_ / "p2p_peers.db";
        clientOpts.storagePath = groupSyncStorePath;
        clientOpts.writerAuth = groupWriterAuth;
        clientOpts.runtimeTrust = trustStore;
        clientOpts.localRole = localRole;
        clientOpts.allowFirstContact = false;
        clientOpts.onDeviceOnly = false;
        clientOpts.timeout = std::chrono::milliseconds(timeoutMs);
        clientOpts.sessionTimeout =
            std::chrono::milliseconds(std::max<std::int64_t>(timeoutMs, kMinSessionTimeoutMs));

        auto clientRes = yams::daemon::p2p::EmbeddedSyncClient::create(std::move(clientOpts));
        if (!clientRes) {
            lastError = clientRes.error().message;
            lastStage = "client_init";
            continue;
        }
        auto& client = *clientRes.value();

        // Outbound publish pass: push local mobile documents into the sync op-store before
        // connecting to peers so mobile-created notes replicate outbound.
        if (contentStore && metadataRepo && localRole == yams::memory_sync::SyncRole::Writer) {
            auto pubRes = publishLocalDocumentsToService(*contentStore, *metadataRepo,
                                                         client.syncService(), groupCorpusId);
            if (pubRes) {
                publishedDocs += pubRes.value();
            } else {
                lastError = pubRes.error().message;
                lastStage = "publish";
            }
        }

        std::size_t groupConnected = 0;
        for (const auto& peer : groupPeers) {
            std::string spkiPin;
            if (!peer.publicKeyPem.empty()) {
                if (auto pinRes = computeSpkiPinFromPublicKeyPem(peer.publicKeyPem)) {
                    spkiPin = std::move(pinRes).value();
                    (void)client.enrollPeer(peer.nodeId, spkiPin);
                }
            }
            const std::string connStr =
                formatLanConnectionString(peer, groupCorpusId, groupEpoch, spkiPin);
            auto res = client.syncWithPeerOnce(connStr);
            if (res) {
                ++groupConnected;
                ++connectedPeers;
                pushedDeltas += res.value().deltasSent;
                pulledDeltas += res.value().deltasReceived;
                appliedDeltas += res.value().merged;
            } else {
                lastError = res.error().message;
                lastStage = "lan_sync";
            }
        }

        // Inbound materialization pass: apply pulled blobs + document metadata into local
        // ContentStore and MetadataRepository so synced documents are immediately queryable.
        if (groupConnected > 0 && contentStore && metadataRepo) {
            auto matRes = materializeServiceToLocal(*contentStore, *metadataRepo,
                                                    client.syncService(), groupCorpusId);
            if (matRes) {
                appliedDocs += matRes.value();
            } else {
                spdlog::warn("[mobile_sync] inbound materialization failed for {}:{}: {}",
                             groupCorpusId, groupEpoch, matRes.error().message);
                lastError = matRes.error().message;
                lastStage = "materialize";
            }
        }
    }

    if (connectedPeers > 0) {
        const std::int64_t syncedAt = nowUnixSec();
        if (auto saved = persistSyncSuccess(syncedAt); !saved) {
            return saved.error();
        }
        nlohmann::json out{
            {"triggered", true},
            {"dryRun", false},
            {"mode", mode},
            {"transport", "lan"},
            {"reachable", true},
            {"connected_peers", connectedPeers},
            {"pushed_deltas", pushedDeltas},
            {"pulled_deltas", pulledDeltas},
            {"applied_deltas", appliedDeltas},
            {"publishedDocs", publishedDocs},
            {"appliedDocs", appliedDocs},
            {"syncedAtUnixSec", syncedAt},
            {"last_sync_unix_sec", syncedAt},
        };
        return out.dump();
    }

    persistSyncError(lastStage, lastError);
    nlohmann::json out{
        {"triggered", false},
        {"dryRun", false},
        {"mode", mode},
        {"transport", "lan"},
        {"reachable", false},
        {"connected_peers", 0U},
        {"reason", "peer_unreachable"},
        {"stage", lastStage},
        {"error", lastError},
        {"syncedAtUnixSec", nowUnixSec()},
        {"last_sync_unix_sec", state.lastSyncUnixSec},
    };
    return out.dump();
}

Result<std::string> MobileSyncStore::remoteSearchJson(std::string_view requestJson) {
    auto reqRes = parseRequestObject(requestJson);
    if (!reqRes) {
        return reqRes.error();
    }
    const auto& req = reqRes.value();

    if (!req.contains("query") || !req["query"].is_string()) {
        return Error{ErrorCode::InvalidArgument, "query is required and must be a string"};
    }
    const std::string query = req["query"].get<std::string>();
    if (query.empty() || query.size() > yams::daemon::p2p::kMaxP2pRemoteSearchQueryBytes) {
        return Error{ErrorCode::InvalidArgument, "query must be non-empty and at most 1024 bytes"};
    }

    std::size_t limit = 20;
    if (req.contains("limit")) {
        const auto& limitField = req["limit"];
        if (!limitField.is_number_integer()) {
            return Error{ErrorCode::InvalidArgument, "limit must be a positive integer"};
        }
        std::uint64_t rawLimit = 0;
        if (limitField.is_number_unsigned()) {
            rawLimit = limitField.get<std::uint64_t>();
        } else {
            const auto signedLimit = limitField.get<std::int64_t>();
            if (signedLimit <= 0) {
                return Error{ErrorCode::InvalidArgument, "limit must be a positive integer"};
            }
            rawLimit = static_cast<std::uint64_t>(signedLimit);
        }
        if (rawLimit == 0) {
            return Error{ErrorCode::InvalidArgument, "limit must be a positive integer"};
        }
        limit = static_cast<std::size_t>(
            std::min<std::uint64_t>(rawLimit, yams::daemon::p2p::kMaxP2pRemoteSearchLimit));
    }

    nlohmann::json tagsArr = nlohmann::json::array();
    if (req.contains("tags")) {
        if (!req["tags"].is_array() ||
            req["tags"].size() > yams::daemon::p2p::kMaxP2pRemoteSearchTags) {
            return Error{ErrorCode::InvalidArgument, "tags must be an array of at most 32 strings"};
        }
        for (const auto& entry : req["tags"]) {
            if (!entry.is_string() || entry.get_ref<const std::string&>().empty() ||
                entry.get_ref<const std::string&>().size() >
                    yams::daemon::p2p::kMaxP2pIdentityBytes) {
                return Error{ErrorCode::InvalidArgument,
                             "tags must contain non-empty strings <= 256 bytes"};
            }
            tagsArr.push_back(entry);
        }
    }

    auto searchTypeRes = stringOption(req, {"searchType", "search_type"}, "hybrid");
    if (!searchTypeRes) {
        return searchTypeRes.error();
    }
    std::string searchType = std::move(searchTypeRes.value());
    if (searchType != "hybrid" && searchType != "semantic" && searchType != "fts") {
        return Error{ErrorCode::InvalidArgument,
                     "searchType must be 'hybrid', 'semantic', or 'fts'"};
    }

    auto peerNodeRes = stringOption(req, {"peerNodeId", "peer_node_id"}, "");
    if (!peerNodeRes) {
        return peerNodeRes.error();
    }
    std::string requestedPeerNodeId = std::move(peerNodeRes.value());

    auto timeoutRes = timeoutOption(req, {"timeoutMs", "timeout_ms"}, kDefaultRemoteSearchTimeoutMs,
                                    kMinRemoteQueryTimeoutMs, kMaxSyncTimeoutMs);
    if (!timeoutRes) {
        return timeoutRes.error();
    }
    std::int64_t timeoutMs = timeoutRes.value();

    auto onDeviceOnlyRes = boolOption(req, {"onDeviceOnly", "on_device_only"}, false);
    if (!onDeviceOnlyRes) {
        return onDeviceOnlyRes.error();
    }
    const bool reqOnDeviceOnly = onDeviceOnlyRes.value();

    PersistedSyncState state;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto stateRes = loadOrInitState(statePath_);
        if (!stateRes) {
            return stateRes.error();
        }
        state = std::move(stateRes).value();
    }

    if (state.onDeviceOnly || reqOnDeviceOnly) {
        return Error{ErrorCode::Unauthorized, "remote search is disabled in on-device-only mode"};
    }

    auto peerRes = resolveLanQueryPeer(state, requestedPeerNodeId);
    if (!peerRes) {
        return peerRes.error();
    }
    const auto& peer = peerRes.value();

    const auto timeout = std::chrono::milliseconds(timeoutMs);
    auto connRes = connectQuerySession(state, peer, timeout);
    if (!connRes) {
        return connRes.error();
    }
    auto conn = std::move(connRes.value());

    nlohmann::json searchFrame{
        {"type", "remote_search"},
        {"query", query},
        {"limit", limit},
        {"tags", std::move(tagsArr)},
        {"search_type", std::move(searchType)},
    };
    if (auto written = writeControlJsonFrame(conn, searchFrame, timeout); !written) {
        conn.close();
        return written.error();
    }

    auto respRes = readControlJsonFrame(conn, timeout);
    (void)writeControlJsonFrame(conn, nlohmann::json{{"type", "bye"}},
                                std::min(timeout, std::chrono::milliseconds(500)));
    conn.close();

    if (!respRes) {
        return respRes.error();
    }
    auto resp = std::move(respRes.value());
    if (!resp.is_object()) {
        return Error{ErrorCode::ValidationError, "invalid remote_search response"};
    }
    const auto respTypeIt = resp.find("type");
    if (respTypeIt == resp.end() || !respTypeIt->is_string() ||
        respTypeIt->get<std::string>() != "remote_search_result") {
        return Error{ErrorCode::ValidationError, "unexpected remote_search response type"};
    }
    const auto respOkIt = resp.find("ok");
    if (respOkIt == resp.end() || !respOkIt->is_boolean()) {
        return Error{ErrorCode::ValidationError, "remote_search ok must be boolean"};
    }
    if (!respOkIt->get<bool>()) {
        std::string error = "remote search failed";
        if (const auto errorIt = resp.find("error"); errorIt != resp.end()) {
            if (!errorIt->is_string()) {
                return Error{ErrorCode::ValidationError, "remote_search error must be a string"};
            }
            error = errorIt->get<std::string>();
        }
        ErrorCode code = ErrorCode::InternalError;
        if (error.find("scope") != std::string::npos ||
            error.find("allowed") != std::string::npos ||
            error.find("unauthorized") != std::string::npos) {
            code = ErrorCode::Unauthorized;
        } else if (error.find("invalid") != std::string::npos ||
                   error.find("must be") != std::string::npos) {
            code = ErrorCode::InvalidArgument;
        } else if (error.find("cancel") != std::string::npos) {
            code = ErrorCode::OperationCancelled;
        }
        return Error{code, error};
    }
    if (!resp.contains("results") || !resp["results"].is_array()) {
        return Error{ErrorCode::ValidationError, "remote_search response missing results array"};
    }
    resp["peerNodeId"] = peer.nodeId;
    return resp.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
}

Result<std::string> MobileSyncStore::remoteFetchJson(std::string_view requestJson) {
    auto reqRes = parseRequestObject(requestJson);
    if (!reqRes) {
        return reqRes.error();
    }
    const auto& req = reqRes.value();

    if (!req.contains("hash") || !req["hash"].is_string()) {
        return Error{ErrorCode::InvalidArgument, "hash is required and must be a string"};
    }
    std::string requestedHash = req["hash"].get<std::string>();
    std::transform(requestedHash.begin(), requestedHash.end(), requestedHash.begin(),
                   [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
    if (!yams::memory_sync::isSha256Digest(requestedHash)) {
        return Error{ErrorCode::InvalidArgument, "hash must be a 64-character hex SHA-256 digest"};
    }

    std::size_t maxBytes = yams::daemon::p2p::kP2pMaxValuePayloadBytes;
    if (req.contains("maxBytes") || req.contains("max_bytes")) {
        const auto& field = req.contains("maxBytes") ? req["maxBytes"] : req["max_bytes"];
        if (!field.is_number_integer()) {
            return Error{ErrorCode::InvalidArgument, "maxBytes must be a positive integer"};
        }
        std::uint64_t rawMax = 0;
        if (field.is_number_unsigned()) {
            rawMax = field.get<std::uint64_t>();
        } else {
            const auto signedMax = field.get<std::int64_t>();
            if (signedMax <= 0) {
                return Error{ErrorCode::InvalidArgument, "maxBytes must be a positive integer"};
            }
            rawMax = static_cast<std::uint64_t>(signedMax);
        }
        if (rawMax == 0) {
            return Error{ErrorCode::InvalidArgument, "maxBytes must be a positive integer"};
        }
        maxBytes = static_cast<std::size_t>(
            std::min<std::uint64_t>(rawMax, yams::daemon::p2p::kP2pMaxValuePayloadBytes));
    }

    auto saveOfflineRes = boolOption(req, {"saveOffline", "save_offline"}, false);
    if (!saveOfflineRes) {
        return saveOfflineRes.error();
    }
    const bool saveOffline = saveOfflineRes.value();
    auto tempPathRes = stringOption(req, {"tempPath", "temp_path"}, "");
    if (!tempPathRes) {
        return tempPathRes.error();
    }
    const std::string tempPath = std::move(tempPathRes.value());
    auto peerNodeRes = stringOption(req, {"peerNodeId", "peer_node_id"}, "");
    if (!peerNodeRes) {
        return peerNodeRes.error();
    }
    const std::string requestedPeerNodeId = std::move(peerNodeRes.value());
    auto onDeviceOnlyRes = boolOption(req, {"onDeviceOnly", "on_device_only"}, false);
    if (!onDeviceOnlyRes) {
        return onDeviceOnlyRes.error();
    }
    const bool reqOnDeviceOnly = onDeviceOnlyRes.value();
    auto timeoutRes = timeoutOption(req, {"timeoutMs", "timeout_ms"}, kDefaultSyncTimeoutMs,
                                    kMinRemoteQueryTimeoutMs, kMaxSyncTimeoutMs);
    if (!timeoutRes) {
        return timeoutRes.error();
    }
    std::int64_t timeoutMs = timeoutRes.value();

    PersistedSyncState state;
    std::shared_ptr<api::IContentStore> contentStore;
    std::shared_ptr<metadata::MetadataRepository> metadataRepo;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto stateRes = loadOrInitState(statePath_);
        if (!stateRes) {
            return stateRes.error();
        }
        state = std::move(stateRes).value();
        contentStore = contentStore_;
        metadataRepo = metadataRepo_;
    }

    if (saveOffline && (!contentStore || !metadataRepo)) {
        return Error{ErrorCode::NotInitialized,
                     "offline save requires local content and metadata storage"};
    }
    if (state.onDeviceOnly || reqOnDeviceOnly) {
        return Error{ErrorCode::Unauthorized, "remote fetch is disabled in on-device-only mode"};
    }

    auto peerRes = resolveLanQueryPeer(state, requestedPeerNodeId);
    if (!peerRes) {
        return peerRes.error();
    }
    const auto& peer = peerRes.value();

    const auto timeout = std::chrono::milliseconds(timeoutMs);
    auto connRes = connectQuerySession(state, peer, timeout);
    if (!connRes) {
        return connRes.error();
    }
    auto conn = std::move(connRes.value());

    nlohmann::json fetchFrame{
        {"type", "remote_fetch"},
        {"hash", requestedHash},
        {"max_bytes", maxBytes},
    };
    if (auto written = writeControlJsonFrame(conn, fetchFrame, timeout); !written) {
        conn.close();
        return written.error();
    }

    auto metaRes = readControlJsonFrame(conn, timeout);
    if (!metaRes) {
        conn.close();
        return metaRes.error();
    }
    const auto& meta = metaRes.value();
    if (!meta.is_object()) {
        conn.close();
        return Error{ErrorCode::ValidationError, "invalid remote_fetch metadata response"};
    }
    const auto readMetaString = [&](const char* key, std::string& out) -> bool {
        const auto it = meta.find(key);
        if (it == meta.end() || !it->is_string()) {
            return false;
        }
        out = it->get<std::string>();
        return true;
    };
    std::string metaType;
    if (!readMetaString("type", metaType) || metaType != "remote_fetch_meta") {
        conn.close();
        return Error{ErrorCode::ValidationError, "unexpected remote_fetch response type"};
    }
    const auto metaOkIt = meta.find("ok");
    if (metaOkIt == meta.end() || !metaOkIt->is_boolean()) {
        conn.close();
        return Error{ErrorCode::ValidationError, "remote_fetch ok must be boolean"};
    }
    if (!metaOkIt->get<bool>()) {
        std::string error = "remote fetch failed";
        if (const auto errorIt = meta.find("error"); errorIt != meta.end()) {
            if (!errorIt->is_string()) {
                conn.close();
                return Error{ErrorCode::ValidationError, "remote_fetch error must be a string"};
            }
            error = errorIt->get<std::string>();
        }
        (void)writeControlJsonFrame(conn, nlohmann::json{{"type", "bye"}},
                                    std::min(timeout, std::chrono::milliseconds(500)));
        conn.close();
        ErrorCode code = ErrorCode::NotFound;
        if (error.find("max_bytes") != std::string::npos ||
            error.find("maxBytes") != std::string::npos) {
            code = ErrorCode::InvalidArgument;
        } else if (error.find("scope") != std::string::npos ||
                   error.find("allowed") != std::string::npos ||
                   error.find("unauthorized") != std::string::npos) {
            code = ErrorCode::Unauthorized;
        } else if (error.find("cancel") != std::string::npos) {
            code = ErrorCode::OperationCancelled;
        }
        return Error{code, error};
    }

    auto payloadRes = conn.readFrame(
        timeout, std::min<std::size_t>(maxBytes, yams::daemon::p2p::kP2pMaxValuePayloadBytes));
    (void)writeControlJsonFrame(conn, nlohmann::json{{"type", "bye"}},
                                std::min(timeout, std::chrono::milliseconds(500)));
    conn.close();

    if (!payloadRes) {
        return payloadRes.error();
    }
    const auto& payload = payloadRes.value();
    if (payload.size() > maxBytes) {
        return Error{ErrorCode::InvalidData, "remote fetch payload exceeded max_bytes"};
    }

    // Cryptographically verify fetched bytes against the requested SHA-256 digest.
    const std::string computedHash =
        yams::crypto::SHA256Hasher::hash(std::span<const std::byte>(payload));
    if (computedHash != requestedHash) {
        return Error{ErrorCode::InvalidData, "remote fetch SHA-256 digest mismatch"};
    }

    const auto readOptionalMetaString =
        [&](const char* key, const std::string& defaultValue) -> Result<std::string> {
        const auto it = meta.find(key);
        if (it == meta.end()) {
            return defaultValue;
        }
        if (!it->is_string()) {
            return Error{ErrorCode::ValidationError,
                         std::string("remote_fetch metadata ") + key + " must be a string"};
        }
        return it->get<std::string>();
    };
    auto titleRes = readOptionalMetaString("title", "");
    if (!titleRes) {
        return titleRes.error();
    }
    auto pathRes = readOptionalMetaString("path", "");
    if (!pathRes) {
        return pathRes.error();
    }
    auto mimeRes = readOptionalMetaString("mime_type", "application/octet-stream");
    if (!mimeRes) {
        return mimeRes.error();
    }
    const std::string title = std::move(titleRes.value());
    const std::string path = std::move(pathRes.value());
    const std::string mimeType = std::move(mimeRes.value());
    nlohmann::json tagsArr = nlohmann::json::array();
    if (const auto tagsIt = meta.find("tags"); tagsIt != meta.end()) {
        if (!tagsIt->is_array()) {
            return Error{ErrorCode::ValidationError, "remote_fetch metadata tags must be an array"};
        }
        for (const auto& tagEntry : *tagsIt) {
            if (tagsArr.size() >= yams::daemon::p2p::kMaxP2pRemoteSearchTags) {
                break;
            }
            if (!tagEntry.is_string()) {
                return Error{ErrorCode::ValidationError,
                             "remote_fetch metadata tags must be strings"};
            }
            const auto& tag = tagEntry.get_ref<const std::string&>();
            if (!tag.empty() && tag.size() <= yams::daemon::p2p::kMaxP2pIdentityBytes) {
                tagsArr.push_back(tag);
            }
        }
    }

    const std::string_view payloadTextView(reinterpret_cast<const char*>(payload.data()),
                                           payload.size());
    const bool validTextPayload =
        isTextLikeForFts(mimeType, payload) && yams::common::isValidUtf8(payloadTextView);

    bool tempWritten = false;
    if (!tempPath.empty()) {
        std::string_view rawBytes(reinterpret_cast<const char*>(payload.data()), payload.size());
        auto written = yams::common::atomicWriteFile(
            std::filesystem::path(tempPath), rawBytes,
            {.restrictiveMode = true, .preservePermissions = false, .fsyncFile = false});
        if (!written) {
            return written.error();
        }
        tempWritten = true;
    }

    bool savedOffline = false;
    if (saveOffline) {
        if (!contentStore || !metadataRepo) {
            return Error{ErrorCode::NotInitialized,
                         "offline save requires local content and metadata storage"};
        }
        auto existingDoc = metadataRepo->getDocumentByHash(requestedHash);
        if (!existingDoc) {
            return existingDoc.error();
        }
        auto contentExists = contentStore->exists(requestedHash);
        if (!contentExists) {
            return contentExists.error();
        }
        const bool newDocument = !existingDoc.value().has_value();
        bool storedContentNow = false;
        if (!contentExists.value()) {
            auto storeRes = contentStore->storeBytes(std::span<const std::byte>(payload));
            if (!storeRes) {
                return storeRes.error();
            }
            storedContentNow = true;
        }
        std::int64_t docId = newDocument ? 0 : existingDoc.value()->id;
        const std::string candidateName = !title.empty() ? title : path;
        std::string safeBaseName = std::filesystem::path(candidateName).filename().string();
        if (safeBaseName.empty() || safeBaseName == "." || safeBaseName == "..") {
            safeBaseName = requestedHash + ".bin";
        }
        if (newDocument) {
            metadata::DocumentInfo doc;
            doc.filePath = "remote://" + peer.nodeId + "/" + safeBaseName;
            doc.fileName = safeBaseName;
            doc.fileExtension = std::filesystem::path(safeBaseName).extension().string();
            doc.fileSize = static_cast<std::int64_t>(payload.size());
            doc.sha256Hash = requestedHash;
            doc.mimeType = mimeType;
            const auto nowSec =
                std::chrono::floor<std::chrono::seconds>(std::chrono::system_clock::now());
            doc.createdTime = nowSec;
            doc.modifiedTime = nowSec;
            doc.indexedTime = nowSec;
            doc.contentExtracted = validTextPayload;
            doc.extractionStatus = metadata::ExtractionStatus::Success;
            metadata::populatePathDerivedFields(doc);
            auto inserted = metadataRepo->insertDocument(doc);
            if (!inserted) {
                if (storedContentNow) {
                    (void)contentStore->remove(requestedHash);
                }
                return inserted.error();
            }
            docId = inserted.value();
        }
        std::vector<std::pair<std::string, std::optional<metadata::MetadataValue>>>
            priorMetadataForRollback;
        const auto rollbackOfflineSave = [&]() {
            if (newDocument) {
                if (docId > 0) {
                    (void)metadataRepo->deleteDocument(docId);
                }
            } else if (docId > 0) {
                for (auto it = priorMetadataForRollback.rbegin();
                     it != priorMetadataForRollback.rend(); ++it) {
                    if (it->second.has_value()) {
                        (void)metadataRepo->setMetadata(docId, it->first, *it->second);
                    } else {
                        (void)metadataRepo->removeMetadata(docId, it->first);
                    }
                }
            }
            if (storedContentNow) {
                (void)contentStore->remove(requestedHash);
            }
        };
        if (newDocument && !peer.corpusId.empty()) {
            auto provRes = metadataRepo->setMetadata(docId, "sync:corpus_id",
                                                     metadata::MetadataValue(peer.corpusId));
            if (!provRes) {
                spdlog::error(
                    "[mobile_sync] failed to persist corpus provenance for offline doc {}: {}",
                    requestedHash, provRes.error().message);
                rollbackOfflineSave();
                return provRes.error();
            }
        }
        for (const auto& tagEntry : tagsArr) {
            const auto& tag = tagEntry.get_ref<const std::string&>();
            const std::string metaKey = "tag:" + tag;
            if (!newDocument) {
                auto prevRes = metadataRepo->getMetadata(docId, metaKey);
                if (!prevRes) {
                    spdlog::error(
                        "[mobile_sync] failed to read prior tag '{}' for offline doc {}: {}", tag,
                        requestedHash, prevRes.error().message);
                    rollbackOfflineSave();
                    return prevRes.error();
                }
                priorMetadataForRollback.emplace_back(metaKey, std::move(prevRes).value());
            }
            auto tagRes = metadataRepo->setMetadata(docId, metaKey, metadata::MetadataValue(tag));
            if (!tagRes) {
                spdlog::error("[mobile_sync] failed to persist tag '{}' for offline doc {}: {}",
                              tag, requestedHash, tagRes.error().message);
                rollbackOfflineSave();
                return tagRes.error();
            }
        }
        if (validTextPayload) {
            std::string text(payloadTextView);
            auto ftsRes = metadataRepo->indexDocumentContent(docId, safeBaseName, text, mimeType);
            if (!ftsRes) {
                spdlog::error("[mobile_sync] failed to FTS-index offline doc {}: {}", requestedHash,
                              ftsRes.error().message);
                rollbackOfflineSave();
                return ftsRes.error();
            }
        }
        savedOffline = true;
    }

    nlohmann::json out{
        {"hash", requestedHash},
        {"title", title},
        {"path", path},
        {"mime_type", mimeType},
        {"size", payload.size()},
        {"tags", std::move(tagsArr)},
        {"savedOffline", savedOffline},
        {"peerNodeId", peer.nodeId},
    };
    if (tempWritten) {
        out["tempPath"] = tempPath;
    } else if (validTextPayload) {
        out["text"] = std::string(payloadTextView);
    } else {
        out["base64"] = base64Encode(payload);
    }
    return out.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
}

} // namespace yams::mobile::sync
