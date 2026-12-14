// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 YAMS Contributors

#include "mobile_sync.h"

#include <yams/common/fs_utils.h>
#include <yams/crypto/encoding.h>
#include <yams/crypto/openssl_raii.h>
#include <yams/daemon/p2p/embedded_sync_client.h>
#include <yams/memory_sync/mailbox_bridge.h>
#include <yams/memory_sync/memory_sync.h>
#include <yams/memory_sync/pairing_uri.h>
#include <yams/memory_sync/sync_trust.h>
#include <yams/memory_sync/writer_auth.h>
#include <yams/storage/mailbox_http_backend.h>
#include <yams/storage/storage_backend.h>

#include <nlohmann/json.hpp>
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
constexpr std::int64_t kDefaultSyncTimeoutMs = 5000;
constexpr std::int64_t kMinSyncTimeoutMs = 100;
constexpr std::int64_t kMaxSyncTimeoutMs = 60000;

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

Result<std::string> computeSpkiPinFromPublicKeyPem(std::string_view publicKeyPem) {
    auto key = loadPublicKeyPem(publicKeyPem);
    if (!key) {
        return Error{ErrorCode::InvalidData, "peer Ed25519 public key PEM is invalid"};
    }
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
    if (auto enrolled = store->enrollPeer(state.localNodeId, state.localPublicKeyPem,
                                          yams::memory_sync::SyncRole::Writer);
        !enrolled) {
        return enrolled.error();
    }
    for (const auto& [_, peer] : state.peers) {
        if (peer.publicKeyPem.empty()) {
            continue;
        }
        // Enrolled inviter/hub peers are authorized corpus writers; counter-bounded revocations
        // are enforced via revokePeer below.
        if (auto enrolled = store->enrollPeer(peer.nodeId, peer.publicKeyPem,
                                              yams::memory_sync::SyncRole::Writer);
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

} // namespace

MobileSyncStore::MobileSyncStore(std::filesystem::path dataDir)
    : dataDir_(std::move(dataDir)), statePath_(dataDir_ / "sync_state.json") {}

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

    // Load state under mutex_ and release before performing any network or storage sync I/O.
    PersistedSyncState state;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto stateRes = loadOrInitState(statePath_);
        if (!stateRes) {
            return stateRes.error();
        }
        state = std::move(stateRes).value();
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

    const std::string effectiveCorpusId = state.corpusId.empty() ? "default" : state.corpusId;
    const std::uint64_t effectiveEpoch = state.epoch > 0 ? state.epoch : 1U;

    // Resolve mailbox target (explicit request overrides peer metadata).
    std::optional<std::filesystem::path> mailboxDirTarget;
    std::string mailboxHttpTarget;
    if (mode == "mailbox" || mode == "auto") {
        if (!reqMailboxDir.empty()) {
            mailboxDirTarget = std::filesystem::path(reqMailboxDir);
        } else if (!reqMailboxUrl.empty()) {
            if (auto localPath = parseFileMailboxPath(reqMailboxUrl)) {
                mailboxDirTarget = std::move(*localPath);
            } else if (isHttpUrl(reqMailboxUrl)) {
                mailboxHttpTarget = reqMailboxUrl;
            } else {
                return Error{ErrorCode::InvalidArgument,
                             "mailbox_url must use http://, https://, or file:// scheme"};
            }
        } else {
            for (const auto& peer : activePeers) {
                if (peer.mailboxUrl.empty()) {
                    continue;
                }
                if (auto localPath = parseFileMailboxPath(peer.mailboxUrl)) {
                    mailboxDirTarget = std::move(*localPath);
                    break;
                }
                if (isHttpUrl(peer.mailboxUrl)) {
                    mailboxHttpTarget = peer.mailboxUrl;
                    break;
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

    const bool hasMailboxTarget = mailboxDirTarget.has_value() || !mailboxHttpTarget.empty();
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

    auto persistLastSync = [&](std::int64_t syncedAt) -> Result<void> {
        std::lock_guard<std::mutex> lock(mutex_);
        auto freshRes = loadOrInitState(statePath_);
        if (!freshRes) {
            return freshRes.error();
        }
        auto fresh = std::move(freshRes).value();
        fresh.lastSyncUnixSec = syncedAt;
        return saveState(statePath_, fresh);
    };

    auto writerAuthRes = buildWriterAuthenticator(state, effectiveCorpusId, effectiveEpoch);
    if (!writerAuthRes) {
        return writerAuthRes.error();
    }
    const auto writerAuth = std::move(writerAuthRes).value();

    const std::filesystem::path localSyncStorePath = dataDir_ / "sync_store";
    {
        std::error_code ec;
        std::filesystem::create_directories(localSyncStorePath, ec);
        if (ec) {
            return Error{ErrorCode::IOError,
                         "failed to create mobile sync store directory: " + ec.message()};
        }
    }

    // 1. Live Mailbox transport (HTTP Bearer or local directory/file://).
    if (hasMailboxTarget) {
        auto trustStoreRes = buildRuntimeTrustStore(state);
        if (!trustStoreRes) {
            return trustStoreRes.error();
        }

        yams::storage::FilesystemBackend localStore;
        yams::storage::BackendConfig localCfg;
        localCfg.type = "filesystem";
        localCfg.localPath = localSyncStorePath;
        if (auto init = localStore.initialize(localCfg); !init) {
            return init.error();
        }

        yams::memory_sync::MemorySyncControl ctrl;
        ctrl.exclusiveBackend = true;
        yams::memory_sync::MemorySyncLoop localLoop(
            localStore, state.localNodeId, effectiveCorpusId, effectiveEpoch,
            /*allowLegacyUnbound=*/false, {}, std::move(ctrl), {}, writerAuth,
            effectiveCorpusId + ":" + std::to_string(effectiveEpoch));
        const auto localRole = yams::memory_sync::parseSyncRole(state.localRole)
                                   .value_or(yams::memory_sync::SyncRole::Writer);
        localLoop.setRuntimeTrust(trustStoreRes.value(), localRole);

        if (auto recovered = localLoop.sync(); !recovered) {
            return recovered.error();
        }

        std::shared_ptr<yams::storage::IStorageBackend> mailboxBackend;
        if (mailboxDirTarget.has_value()) {
            std::error_code ec;
            std::filesystem::create_directories(*mailboxDirTarget, ec);
            if (ec) {
                return Error{ErrorCode::IOError,
                             "failed to access mailbox directory: " + ec.message()};
            }
            auto fsMailbox = std::make_shared<yams::storage::FilesystemBackend>();
            yams::storage::BackendConfig mbCfg;
            mbCfg.type = "filesystem";
            mbCfg.localPath = *mailboxDirTarget;
            if (auto init = fsMailbox->initialize(mbCfg); !init) {
                return init.error();
            }
            mailboxBackend = std::move(fsMailbox);
        } else {
            yams::storage::MailboxHttpBackend::Config httpCfg;
            httpCfg.mode = yams::storage::MailboxHttpBackend::Mode::BearerHttp;
            httpCfg.endpoint = mailboxHttpTarget;
            httpCfg.secretKey = reqBearerToken;
            httpCfg.timeoutMs = static_cast<long>(timeoutMs);
            mailboxBackend =
                std::make_shared<yams::storage::MailboxHttpBackend>(std::move(httpCfg));
        }

        yams::memory_sync::MailboxBridge bridge(localLoop, std::move(mailboxBackend));
        auto syncRes = bridge.syncOnce();
        if (syncRes) {
            const auto& stats = syncRes.value();
            const std::int64_t syncedAt = nowUnixSec();
            if (auto saved = persistLastSync(syncedAt); !saved) {
                return saved.error();
            }
            nlohmann::json out{
                {"triggered", true},
                {"dryRun", false},
                {"mode", mode},
                {"transport", "mailbox"},
                {"reachable", true},
                {"pushed_deltas", stats.push.deltasUploaded},
                {"pulled_deltas", stats.pull.deltasFetched},
                {"applied_deltas", stats.pull.deltasApplied},
                {"replayed_deltas", stats.pull.deltasReplayed},
                {"quarantined_deltas", stats.pull.deltasQuarantined},
                {"syncedAtUnixSec", syncedAt},
                {"last_sync_unix_sec", syncedAt},
            };
            return out.dump();
        }

        if (mode == "mailbox" || lanPeers.empty()) {
            nlohmann::json out{
                {"triggered", false},
                {"dryRun", false},
                {"mode", mode},
                {"transport", "mailbox"},
                {"reachable", false},
                {"reason", "mailbox_unreachable"},
                {"error", syncRes.error().message},
                {"syncedAtUnixSec", nowUnixSec()},
                {"last_sync_unix_sec", state.lastSyncUnixSec},
            };
            return out.dump();
        }
    }

    // 2. Live LAN client-only transport (short-lived EmbeddedSyncClient, never listens).
    yams::daemon::p2p::EmbeddedSyncClientOptions clientOpts;
    clientOpts.nodeId = state.localNodeId;
    clientOpts.corpusId = effectiveCorpusId;
    clientOpts.corpusEpoch = effectiveEpoch;
    clientOpts.privateKeyPem = state.localPrivateKeyPem;
    clientOpts.databasePath = dataDir_ / "p2p_peers.db";
    clientOpts.storagePath = localSyncStorePath;
    clientOpts.writerAuth = writerAuth;
    clientOpts.allowFirstContact = false;
    clientOpts.onDeviceOnly = false;
    clientOpts.timeout = std::chrono::milliseconds(timeoutMs);
    clientOpts.sessionTimeout = std::chrono::milliseconds(std::max<std::int64_t>(timeoutMs, 10000));

    auto clientRes = yams::daemon::p2p::EmbeddedSyncClient::create(std::move(clientOpts));
    if (!clientRes) {
        return clientRes.error();
    }
    auto& client = *clientRes.value();

    std::size_t connectedPeers = 0;
    std::size_t pushedDeltas = 0;
    std::size_t pulledDeltas = 0;
    std::size_t appliedDeltas = 0;
    std::string lastError;

    for (const auto& peer : lanPeers) {
        std::string spkiPin;
        if (!peer.publicKeyPem.empty()) {
            if (auto pinRes = computeSpkiPinFromPublicKeyPem(peer.publicKeyPem)) {
                spkiPin = std::move(pinRes).value();
                (void)client.enrollPeer(peer.nodeId, spkiPin);
            }
        }
        const std::string connStr =
            formatLanConnectionString(peer, effectiveCorpusId, effectiveEpoch, spkiPin);
        auto res = client.syncWithPeerOnce(connStr);
        if (res) {
            ++connectedPeers;
            pushedDeltas += res.value().deltasSent;
            pulledDeltas += res.value().deltasReceived;
            appliedDeltas += res.value().merged;
        } else {
            lastError = res.error().message;
        }
    }

    if (connectedPeers > 0) {
        const std::int64_t syncedAt = nowUnixSec();
        if (auto saved = persistLastSync(syncedAt); !saved) {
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
            {"syncedAtUnixSec", syncedAt},
            {"last_sync_unix_sec", syncedAt},
        };
        return out.dump();
    }

    nlohmann::json out{
        {"triggered", false},
        {"dryRun", false},
        {"mode", mode},
        {"transport", "lan"},
        {"reachable", false},
        {"connected_peers", 0U},
        {"reason", "peer_unreachable"},
        {"error", lastError},
        {"syncedAtUnixSec", nowUnixSec()},
        {"last_sync_unix_sec", state.lastSyncUnixSec},
    };
    return out.dump();
}

} // namespace yams::mobile::sync
