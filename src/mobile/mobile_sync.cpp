// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 YAMS Contributors

#include "mobile_sync.h"

#include <yams/common/fs_utils.h>
#include <yams/crypto/encoding.h>
#include <yams/crypto/openssl_raii.h>
#include <yams/memory_sync/pairing_uri.h>
#include <yams/memory_sync/sync_trust.h>

#include <nlohmann/json.hpp>
#include <openssl/bio.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/pem.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace yams::mobile::sync {

namespace {

constexpr int kProtocolVersion = 1;
constexpr std::int64_t kDefaultInviteTtlSec = 600;
constexpr std::int64_t kMaxInviteTtlSec = 86400 * 30;
constexpr std::uint16_t kDefaultPort = 8443;
constexpr std::size_t kMaxRequestJsonBytes = 64U * 1024U;

std::int64_t nowUnixSec() {
    return std::chrono::duration_cast<std::chrono::seconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

Result<std::array<std::uint8_t, 16>> generateRandomBytes16() {
    std::array<std::uint8_t, 16> bytes{};
    if (auto res = yams::crypto::randomBytes(bytes); !res) {
        return res.error();
    }
    return bytes;
}

Result<std::pair<std::string, std::string>> generateEd25519KeyPair() {
    yams::crypto::PkeyCtxPtr ctx(EVP_PKEY_CTX_new_id(EVP_PKEY_ED25519, nullptr));
    if (!ctx || EVP_PKEY_keygen_init(ctx.get()) <= 0) {
        return Error{ErrorCode::InternalError, "failed to initialize Ed25519 keygen"};
    }
    EVP_PKEY* rawKey = nullptr;
    if (EVP_PKEY_keygen(ctx.get(), &rawKey) <= 0 || !rawKey) {
        return Error{ErrorCode::InternalError, "failed to generate Ed25519 key pair"};
    }
    yams::crypto::PkeyPtr key(rawKey);

    yams::crypto::BioPtr privBio(BIO_new(BIO_s_mem()));
    yams::crypto::BioPtr pubBio(BIO_new(BIO_s_mem()));
    if (!privBio || !pubBio ||
        PEM_write_bio_PrivateKey(privBio.get(), key.get(), nullptr, nullptr, 0, nullptr, nullptr) !=
            1 ||
        PEM_write_bio_PUBKEY(pubBio.get(), key.get()) != 1) {
        return Error{ErrorCode::InternalError, "failed to serialize Ed25519 key pair"};
    }

    char* privData = nullptr;
    const long privLen = BIO_get_mem_data(privBio.get(), &privData);
    char* pubData = nullptr;
    const long pubLen = BIO_get_mem_data(pubBio.get(), &pubData);
    if (privLen <= 0 || pubLen <= 0 || !privData || !pubData) {
        return Error{ErrorCode::InternalError, "failed to read serialized Ed25519 PEM"};
    }
    return std::pair<std::string, std::string>{
        std::string(privData, static_cast<std::size_t>(privLen)),
        std::string(pubData, static_cast<std::size_t>(pubLen)),
    };
}

yams::crypto::PkeyPtr loadPrivateKeyPem(std::string_view pem) {
    yams::crypto::BioPtr bio(BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size())));
    if (!bio) {
        return nullptr;
    }
    yams::crypto::PkeyPtr key(PEM_read_bio_PrivateKey(bio.get(), nullptr, nullptr, nullptr));
    if (!key || EVP_PKEY_base_id(key.get()) != EVP_PKEY_ED25519) {
        return nullptr;
    }
    return key;
}

yams::crypto::PkeyPtr loadPublicKeyPem(std::string_view pem) {
    yams::crypto::BioPtr bio(BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size())));
    if (!bio) {
        return nullptr;
    }
    yams::crypto::PkeyPtr key(PEM_read_bio_PUBKEY(bio.get(), nullptr, nullptr, nullptr));
    if (!key || EVP_PKEY_base_id(key.get()) != EVP_PKEY_ED25519) {
        return nullptr;
    }
    return key;
}

Result<std::string> signEd25519Hex(std::string_view privateKeyPem, std::string_view payload) {
    auto key = loadPrivateKeyPem(privateKeyPem);
    if (!key) {
        return Error{ErrorCode::InvalidState, "local Ed25519 private key is invalid"};
    }
    yams::crypto::MdCtxPtr mdCtx(EVP_MD_CTX_new());
    if (!mdCtx || EVP_DigestSignInit(mdCtx.get(), nullptr, nullptr, nullptr, key.get()) != 1) {
        return Error{ErrorCode::InternalError, "failed to initialize Ed25519 signing"};
    }
    std::array<std::uint8_t, 64> sig{};
    std::size_t sigLen = sig.size();
    if (EVP_DigestSign(mdCtx.get(), sig.data(), &sigLen,
                       reinterpret_cast<const unsigned char*>(payload.data()),
                       payload.size()) != 1 ||
        sigLen != sig.size()) {
        return Error{ErrorCode::InternalError, "Ed25519 signing failed"};
    }
    return yams::crypto::hexEncode(sig);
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
        !loadPrivateKeyPem(state.localPrivateKeyPem) ||
        !loadPublicKeyPem(state.localPublicKeyPem)) {
        auto kp = generateEd25519KeyPair();
        if (!kp) {
            return kp.error();
        }
        state.localPrivateKeyPem = std::move(kp.value().first);
        state.localPublicKeyPem = std::move(kp.value().second);
        needsSave = true;
    }

    if (needsSave) {
        if (auto saved = saveState(path, state); !saved) {
            return saved.error();
        }
    }

    return state;
}

} // namespace

MobileSyncStore::MobileSyncStore(std::filesystem::path dataDir)
    : statePath_(std::move(dataDir) / "sync_state.json") {}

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
        {"protocolVersion", state.protocolVersion}, {"corpusId", state.corpusId},
        {"localNodeId", state.localNodeId},         {"localRole", state.localRole},
        {"onDeviceOnly", state.onDeviceOnly},       {"peers", std::move(peersArr)},
        {"pendingDeltas", state.pendingDeltas},     {"lastSyncUnixSec", state.lastSyncUnixSec},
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

    auto sigHexRes = signEd25519Hex(state.localPrivateKeyPem, inviteToken.canonicalPayload());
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
        if (state.corpusId == "default" || state.corpusId.empty()) {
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

    std::lock_guard<std::mutex> lock(mutex_);
    auto stateRes = loadOrInitState(statePath_);
    if (!stateRes) {
        return stateRes.error();
    }
    auto state = std::move(stateRes).value();

    if (state.onDeviceOnly) {
        return Error{ErrorCode::OperationCancelled,
                     "sync is disabled while on-device-only mode is active"};
    }

    std::uint64_t peerCount = 0;
    for (const auto& [_, peer] : state.peers) {
        if (peer.revoked) {
            continue;
        }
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

    const std::int64_t syncedAtUnixSec = nowUnixSec();
    if (!dryRun) {
        return Error{ErrorCode::NotSupported,
                     "live mobile sync transport is not wired in embedded mode; use dryRun:true"};
    }

    nlohmann::json out{
        {"triggered", false},
        {"dryRun", true},
        {"mode", mode},
        {"peerCount", peerCount},
        {"syncedAtUnixSec", syncedAtUnixSec},
    };
    return out.dump();
}

} // namespace yams::mobile::sync
