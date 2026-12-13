// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (c) 2026 YAMS Contributors

#include "mobile_sync.h"

#include <yams/common/fs_utils.h>
#include <yams/crypto/hasher.h>

#include <nlohmann/json.hpp>
#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/rand.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <memory>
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

std::int64_t nowUnixSec() {
    return std::chrono::duration_cast<std::chrono::seconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

std::string hexEncode(std::span<const std::uint8_t> bytes) {
    static constexpr char kHex[] = "0123456789abcdef";
    std::string out(bytes.size() * 2U, '\0');
    for (std::size_t i = 0; i < bytes.size(); ++i) {
        out[i * 2U] = kHex[(bytes[i] >> 4U) & 0x0FU];
        out[i * 2U + 1U] = kHex[bytes[i] & 0x0FU];
    }
    return out;
}

bool isValidHex(std::string_view text, std::size_t expectedLen) {
    if (text.size() != expectedLen) {
        return false;
    }
    return std::all_of(text.begin(), text.end(), [](unsigned char c) {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
    });
}

std::string toLowerHex(std::string_view text) {
    std::string out(text);
    for (char& c : out) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    return out;
}

Result<std::array<std::uint8_t, 16>> generateRandomBytes16() {
    std::array<std::uint8_t, 16> bytes{};
    if (RAND_bytes(bytes.data(), static_cast<int>(bytes.size())) != 1) {
        return Error{ErrorCode::InternalError, "cryptographic RNG failed to generate entropy"};
    }
    return bytes;
}

using EvpPkeyPtr = std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)>;
using EvpPkeyCtxPtr = std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)>;
using EvpMdCtxPtr = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;
using BioPtr = std::unique_ptr<BIO, decltype(&BIO_free)>;

Result<std::pair<std::string, std::string>> generateEd25519KeyPair() {
    EvpPkeyCtxPtr ctx(EVP_PKEY_CTX_new_id(EVP_PKEY_ED25519, nullptr), &EVP_PKEY_CTX_free);
    if (!ctx || EVP_PKEY_keygen_init(ctx.get()) <= 0) {
        return Error{ErrorCode::InternalError, "failed to initialize Ed25519 keygen"};
    }
    EVP_PKEY* rawKey = nullptr;
    if (EVP_PKEY_keygen(ctx.get(), &rawKey) <= 0 || !rawKey) {
        return Error{ErrorCode::InternalError, "failed to generate Ed25519 key pair"};
    }
    EvpPkeyPtr key(rawKey, &EVP_PKEY_free);

    BioPtr privBio(BIO_new(BIO_s_mem()), &BIO_free);
    BioPtr pubBio(BIO_new(BIO_s_mem()), &BIO_free);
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

EvpPkeyPtr loadPrivateKeyPem(std::string_view pem) {
    BioPtr bio(BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size())), &BIO_free);
    if (!bio) {
        return {nullptr, &EVP_PKEY_free};
    }
    EVP_PKEY* raw = PEM_read_bio_PrivateKey(bio.get(), nullptr, nullptr, nullptr);
    if (!raw || EVP_PKEY_base_id(raw) != EVP_PKEY_ED25519) {
        if (raw) {
            EVP_PKEY_free(raw);
        }
        return {nullptr, &EVP_PKEY_free};
    }
    return {raw, &EVP_PKEY_free};
}

EvpPkeyPtr loadPublicKeyPem(std::string_view pem) {
    BioPtr bio(BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size())), &BIO_free);
    if (!bio) {
        return {nullptr, &EVP_PKEY_free};
    }
    EVP_PKEY* raw = PEM_read_bio_PUBKEY(bio.get(), nullptr, nullptr, nullptr);
    if (!raw || EVP_PKEY_base_id(raw) != EVP_PKEY_ED25519) {
        if (raw) {
            EVP_PKEY_free(raw);
        }
        return {nullptr, &EVP_PKEY_free};
    }
    return {raw, &EVP_PKEY_free};
}

Result<std::string> signEd25519Hex(std::string_view privateKeyPem, std::string_view payload) {
    auto key = loadPrivateKeyPem(privateKeyPem);
    if (!key) {
        return Error{ErrorCode::InvalidState, "local Ed25519 private key is invalid"};
    }
    EvpMdCtxPtr mdCtx(EVP_MD_CTX_new(), &EVP_MD_CTX_free);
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
    return hexEncode(sig);
}

bool verifyEd25519Hex(std::string_view publicKeyPem, std::string_view payload,
                      std::string_view sigHex) {
    if (!isValidHex(sigHex, 128U)) {
        return false;
    }
    auto key = loadPublicKeyPem(publicKeyPem);
    if (!key) {
        return false;
    }
    auto nibble = [](char c) -> std::uint8_t {
        if (c >= '0' && c <= '9') {
            return static_cast<std::uint8_t>(c - '0');
        }
        if (c >= 'a' && c <= 'f') {
            return static_cast<std::uint8_t>(10 + (c - 'a'));
        }
        return static_cast<std::uint8_t>(10 + (c - 'A'));
    };
    std::array<std::uint8_t, 64> sig{};
    for (std::size_t i = 0; i < sig.size(); ++i) {
        sig[i] =
            static_cast<std::uint8_t>((nibble(sigHex[i * 2U]) << 4U) | nibble(sigHex[i * 2U + 1U]));
    }
    EvpMdCtxPtr mdCtx(EVP_MD_CTX_new(), &EVP_MD_CTX_free);
    if (!mdCtx || EVP_DigestVerifyInit(mdCtx.get(), nullptr, nullptr, nullptr, key.get()) != 1) {
        return false;
    }
    return EVP_DigestVerify(mdCtx.get(), sig.data(), sig.size(),
                            reinterpret_cast<const unsigned char*>(payload.data()),
                            payload.size()) == 1;
}

std::string canonicalInviteSignPayload(std::string_view corpusId, std::uint64_t epoch,
                                       std::string_view role, std::string_view inviterNodeId,
                                       std::string_view inviterPubKey, std::string_view nonceHex,
                                       std::int64_t expiresAtUnixSec, std::string_view host,
                                       std::uint16_t port, std::string_view mailboxUrl) {
    return nlohmann::json::array({"yams-sync-invite-v1", corpusId, epoch, role, inviterNodeId,
                                  inviterPubKey, nonceHex, expiresAtUnixSec, host, port,
                                  mailboxUrl})
        .dump();
}

std::string sha256Hex(std::string_view input) {
    return yams::crypto::SHA256Hasher::hash(
        std::as_bytes(std::span<const char>(input.data(), input.size())));
}

std::string base64UrlEncode(std::string_view input) {
    static constexpr char kAlphabet[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    std::string out;
    out.reserve(((input.size() + 2U) / 3U) * 4U);

    std::size_t i = 0;
    while (i + 3U <= input.size()) {
        const std::uint32_t triple =
            (static_cast<std::uint32_t>(static_cast<unsigned char>(input[i])) << 16U) |
            (static_cast<std::uint32_t>(static_cast<unsigned char>(input[i + 1U])) << 8U) |
            static_cast<std::uint32_t>(static_cast<unsigned char>(input[i + 2U]));
        out.push_back(kAlphabet[(triple >> 18U) & 0x3FU]);
        out.push_back(kAlphabet[(triple >> 12U) & 0x3FU]);
        out.push_back(kAlphabet[(triple >> 6U) & 0x3FU]);
        out.push_back(kAlphabet[triple & 0x3FU]);
        i += 3U;
    }

    const std::size_t rem = input.size() - i;
    if (rem == 1U) {
        const std::uint32_t v = static_cast<std::uint32_t>(static_cast<unsigned char>(input[i]))
                                << 16U;
        out.push_back(kAlphabet[(v >> 18U) & 0x3FU]);
        out.push_back(kAlphabet[(v >> 12U) & 0x3FU]);
    } else if (rem == 2U) {
        const std::uint32_t v =
            (static_cast<std::uint32_t>(static_cast<unsigned char>(input[i])) << 16U) |
            (static_cast<std::uint32_t>(static_cast<unsigned char>(input[i + 1U])) << 8U);
        out.push_back(kAlphabet[(v >> 18U) & 0x3FU]);
        out.push_back(kAlphabet[(v >> 12U) & 0x3FU]);
        out.push_back(kAlphabet[(v >> 6U) & 0x3FU]);
    }
    return out;
}

std::optional<std::string> base64UrlDecode(std::string_view input) {
    if (input.empty() || (input.size() % 4U) == 1U) {
        return std::nullopt;
    }
    auto decodeChar = [](char c) -> int {
        if (c >= 'A' && c <= 'Z')
            return c - 'A';
        if (c >= 'a' && c <= 'z')
            return c - 'a' + 26;
        if (c >= '0' && c <= '9')
            return c - '0' + 52;
        if (c == '-')
            return 62;
        if (c == '_')
            return 63;
        return -1;
    };

    std::string out;
    out.reserve((input.size() * 3U) / 4U);

    std::uint32_t buffer = 0;
    int bits = 0;
    for (char c : input) {
        if (c == '=') {
            break;
        }
        const int val = decodeChar(c);
        if (val < 0) {
            return std::nullopt;
        }
        buffer = (buffer << 6U) | static_cast<std::uint32_t>(val);
        bits += 6;
        if (bits >= 8) {
            bits -= 8;
            out.push_back(static_cast<char>((buffer >> static_cast<unsigned>(bits)) & 0xFFU));
        }
    }
    return out;
}

std::string urlEncode(std::string_view value) {
    static constexpr char kHex[] = "0123456789ABCDEF";
    std::string out;
    out.reserve(value.size());
    for (unsigned char c : value) {
        if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
            out.push_back(static_cast<char>(c));
        } else {
            out.push_back('%');
            out.push_back(kHex[(c >> 4U) & 0x0FU]);
            out.push_back(kHex[c & 0x0FU]);
        }
    }
    return out;
}

std::optional<std::string> urlDecode(std::string_view value) {
    auto hexVal = [](char c) -> int {
        if (c >= '0' && c <= '9')
            return c - '0';
        if (c >= 'a' && c <= 'f')
            return c - 'a' + 10;
        if (c >= 'A' && c <= 'F')
            return c - 'A' + 10;
        return -1;
    };
    std::string out;
    out.reserve(value.size());
    for (std::size_t i = 0; i < value.size(); ++i) {
        if (value[i] == '%') {
            if (i + 2U >= value.size()) {
                return std::nullopt;
            }
            const int hi = hexVal(value[i + 1U]);
            const int lo = hexVal(value[i + 2U]);
            if (hi < 0 || lo < 0) {
                return std::nullopt;
            }
            out.push_back(static_cast<char>((hi << 4) | lo));
            i += 2U;
        } else {
            out.push_back(value[i]);
        }
    }
    return out;
}

bool isValidRole(std::string_view role) {
    return role == "writer" || role == "reader";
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

std::string deriveSasCode(const std::string& corpusId, std::uint64_t epoch, const std::string& role,
                          const std::string& peerNodeId, const std::string& nonceHex,
                          const std::string& localNodeId) {
    const std::string transcript = nlohmann::json::array({"yams-sync-sas-v1", corpusId, epoch, role,
                                                          peerNodeId, nonceHex, localNodeId})
                                       .dump();
    const std::string digestHex = sha256Hex(transcript);

    auto hexByte = [&](std::size_t idx) -> std::uint32_t {
        auto nibble = [](char c) -> std::uint32_t {
            if (c >= '0' && c <= '9')
                return static_cast<std::uint32_t>(c - '0');
            if (c >= 'a' && c <= 'f')
                return static_cast<std::uint32_t>(c - 'a' + 10);
            return static_cast<std::uint32_t>(c - 'A' + 10);
        };
        return (nibble(digestHex[idx * 2U]) << 4U) | nibble(digestHex[idx * 2U + 1U]);
    };

    const std::uint32_t value =
        (hexByte(0) << 24U) | (hexByte(1) << 16U) | (hexByte(2) << 8U) | hexByte(3);
    const std::uint32_t code = value % 1000000U;
    char buf[8]{};
    std::snprintf(buf, sizeof(buf), "%06u", code);
    return std::string(buf, 6);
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
};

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
    std::error_code ec;
    yams::common::ensureDirectories(path.parent_path());

    const auto tmpPath = path.parent_path() / (path.filename().string() + ".tmp");
    {
        std::ofstream out(tmpPath, std::ios::binary | std::ios::trunc);
        if (!out) {
            return Error{ErrorCode::IOError, "failed to open sync state file for writing"};
        }
        const std::string serialized = stateToJson(state).dump(2);
        out.write(serialized.data(), static_cast<std::streamsize>(serialized.size()));
        out.flush();
        if (!out) {
            return Error{ErrorCode::IOError, "failed to write sync state file"};
        }
    }

#ifdef _WIN32
    if (std::filesystem::exists(path, ec) && !ec) {
        std::filesystem::remove(path, ec);
    }
    ec.clear();
#endif
    std::filesystem::rename(tmpPath, path, ec);
    if (ec) {
        std::filesystem::remove(tmpPath, ec);
        return Error{ErrorCode::IOError, "failed to commit sync state file"};
    }
    return {};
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

        if (!isValidRole(state.localRole)) {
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
        state.localNodeId =
            "node-" + hexEncode(std::span<const std::uint8_t>(rnd.value().data(), 8U));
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

struct ParsedInviteUri {
    std::string host;
    std::uint16_t port = 0;
    std::string corpusId;
    std::uint64_t epoch = 0;
    std::string role;
    std::string peerNodeId;
    std::string inviterPubKey;
    std::string nonceHex;
    std::int64_t expiresAtUnixSec = 0;
    std::string token;
    std::string mailboxUrl;
};

Result<ParsedInviteUri> parseInviteUri(std::string_view uri) {
    constexpr std::string_view kScheme = "yams://";
    if (!uri.starts_with(kScheme)) {
        return Error{ErrorCode::InvalidArgument, "invite URI must start with yams://"};
    }
    std::string_view rest = uri.substr(kScheme.size());
    if (rest.empty() || rest.find('#') != std::string_view::npos ||
        rest.find('@') != std::string_view::npos) {
        return Error{ErrorCode::InvalidArgument, "invite URI contains invalid characters"};
    }

    const auto queryPos = rest.find('?');
    if (queryPos == std::string_view::npos || queryPos == 0) {
        return Error{ErrorCode::InvalidArgument, "invite URI is missing query parameters"};
    }

    const std::string_view authority = rest.substr(0, queryPos);
    const std::string_view query = rest.substr(queryPos + 1U);
    if (authority.find('/') != std::string_view::npos) {
        return Error{ErrorCode::InvalidArgument, "invite URI authority must not contain path"};
    }

    ParsedInviteUri parsed;
    std::string_view portText;
    if (authority.starts_with('[')) {
        const auto close = authority.find(']');
        if (close == std::string_view::npos || close <= 1U || close + 1U >= authority.size() ||
            authority[close + 1U] != ':') {
            return Error{ErrorCode::InvalidArgument, "invalid bracketed host in invite URI"};
        }
        parsed.host = std::string(authority.substr(1U, close - 1U));
        portText = authority.substr(close + 2U);
    } else {
        const auto colon = authority.rfind(':');
        if (colon == std::string_view::npos || colon == 0 || colon + 1U >= authority.size() ||
            authority.find(':') != colon) {
            return Error{ErrorCode::InvalidArgument, "invite URI authority must be host:port"};
        }
        parsed.host = std::string(authority.substr(0, colon));
        portText = authority.substr(colon + 1U);
    }

    if (!isValidHost(parsed.host)) {
        return Error{ErrorCode::InvalidArgument, "invalid host in invite URI"};
    }

    try {
        std::size_t idx = 0;
        const auto portNum = std::stoul(std::string(portText), &idx, 10);
        if (idx != portText.size() || portNum == 0 || portNum > 65535UL) {
            return Error{ErrorCode::InvalidArgument, "invite URI port must be in 1..65535"};
        }
        parsed.port = static_cast<std::uint16_t>(portNum);
    } catch (...) {
        return Error{ErrorCode::InvalidArgument, "invalid port in invite URI"};
    }

    std::unordered_map<std::string, std::string> params;
    std::size_t offset = 0;
    while (offset < query.size()) {
        const auto amp = query.find('&', offset);
        const auto pair = query.substr(offset, amp == std::string_view::npos ? query.size() - offset
                                                                             : amp - offset);
        const auto eq = pair.find('=');
        if (eq == std::string_view::npos || eq == 0) {
            return Error{ErrorCode::InvalidArgument, "malformed query parameter in invite URI"};
        }
        const std::string key(pair.substr(0, eq));
        const auto decoded = urlDecode(pair.substr(eq + 1U));
        if (!decoded) {
            return Error{ErrorCode::InvalidArgument, "invalid percent-encoding in invite URI"};
        }
        if (!params.emplace(key, *decoded).second) {
            return Error{ErrorCode::InvalidArgument, "duplicate query parameter in invite URI"};
        }
        if (amp == std::string_view::npos) {
            break;
        }
        offset = amp + 1U;
    }

    auto requireParam = [&](const char* key) -> Result<std::string> {
        auto it = params.find(key);
        if (it == params.end() || it->second.empty()) {
            return Error{ErrorCode::InvalidArgument,
                         std::string("missing required invite URI parameter: ") + key};
        }
        return it->second;
    };

    auto corpusRes = requireParam("corpus");
    if (!corpusRes)
        return corpusRes.error();
    parsed.corpusId = std::move(corpusRes).value();
    if (!isValidIdentifier(parsed.corpusId)) {
        return Error{ErrorCode::InvalidArgument, "invalid corpusId in invite URI"};
    }

    auto epochStrRes = requireParam("epoch");
    if (!epochStrRes)
        return epochStrRes.error();
    try {
        std::size_t idx = 0;
        const auto epochVal = std::stoull(epochStrRes.value(), &idx, 10);
        if (idx != epochStrRes.value().size() || epochVal == 0) {
            return Error{ErrorCode::InvalidArgument, "invite URI epoch must be positive"};
        }
        parsed.epoch = epochVal;
    } catch (...) {
        return Error{ErrorCode::InvalidArgument, "invalid epoch in invite URI"};
    }

    auto roleRes = requireParam("role");
    if (!roleRes)
        return roleRes.error();
    parsed.role = std::move(roleRes).value();
    if (!isValidRole(parsed.role)) {
        return Error{ErrorCode::InvalidArgument, "invite URI role must be writer or reader"};
    }

    auto nodeRes = requireParam("node");
    if (!nodeRes)
        return nodeRes.error();
    parsed.peerNodeId = std::move(nodeRes).value();
    if (!isValidIdentifier(parsed.peerNodeId)) {
        return Error{ErrorCode::InvalidArgument, "invalid peer node ID in invite URI"};
    }

    auto nonceRes = requireParam("nonce");
    if (!nonceRes)
        return nonceRes.error();
    if (!isValidHex(nonceRes.value(), 32U)) {
        return Error{ErrorCode::InvalidArgument, "invite URI nonce must be 32 hex chars"};
    }
    parsed.nonceHex = toLowerHex(nonceRes.value());

    auto expRes = requireParam("exp");
    if (!expRes)
        return expRes.error();
    try {
        std::size_t idx = 0;
        const auto expVal = std::stoll(expRes.value(), &idx, 10);
        if (idx != expRes.value().size() || expVal <= 0) {
            return Error{ErrorCode::InvalidArgument, "invite URI expiration must be positive"};
        }
        parsed.expiresAtUnixSec = expVal;
    } catch (...) {
        return Error{ErrorCode::InvalidArgument, "invalid expiration in invite URI"};
    }

    auto tokenRes = requireParam("token");
    if (!tokenRes)
        return tokenRes.error();
    parsed.token = std::move(tokenRes).value();

    if (auto it = params.find("mailbox"); it != params.end()) {
        parsed.mailboxUrl = it->second;
    }

    // Decode and cross-check the signed token payload against URI fields.
    const auto decodedToken = base64UrlDecode(parsed.token);
    if (!decodedToken) {
        return Error{ErrorCode::InvalidArgument, "invalid base64url invite token"};
    }
    const auto tokenJson = nlohmann::json::parse(*decodedToken, nullptr, false);
    if (tokenJson.is_discarded() || !tokenJson.is_object()) {
        return Error{ErrorCode::InvalidArgument, "invite token payload is not valid JSON"};
    }
    const std::string inviterPubKey = tokenJson.value("inviterPubKey", std::string{});
    const std::string sigHex = tokenJson.value("sig", std::string{});
    if (tokenJson.value("v", 0) != kProtocolVersion ||
        tokenJson.value("corpusId", std::string{}) != parsed.corpusId ||
        tokenJson.value("epoch", std::uint64_t{0}) != parsed.epoch ||
        tokenJson.value("role", std::string{}) != parsed.role ||
        tokenJson.value("inviterNodeId", std::string{}) != parsed.peerNodeId ||
        toLowerHex(tokenJson.value("nonceHex", std::string{})) != parsed.nonceHex ||
        tokenJson.value("expiresAtUnixSec", std::int64_t{0}) != parsed.expiresAtUnixSec ||
        inviterPubKey.empty()) {
        return Error{ErrorCode::InvalidArgument,
                     "invite token payload does not match URI parameters"};
    }
    const std::string signInput = canonicalInviteSignPayload(
        parsed.corpusId, parsed.epoch, parsed.role, parsed.peerNodeId, inviterPubKey,
        parsed.nonceHex, parsed.expiresAtUnixSec, parsed.host, parsed.port, parsed.mailboxUrl);
    if (!verifyEd25519Hex(inviterPubKey, signInput, sigHex)) {
        return Error{ErrorCode::InvalidArgument,
                     "invite token Ed25519 signature verification failed"};
    }
    parsed.inviterPubKey = inviterPubKey;

    return parsed;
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
    auto req = nlohmann::json::parse(requestJson, nullptr, false);
    if (req.is_discarded() || !req.is_object()) {
        return Error{ErrorCode::InvalidArgument, "request_json must be a valid JSON object"};
    }

    if (!req.contains("host") || !req["host"].is_string()) {
        return Error{ErrorCode::InvalidArgument, "host is required and must be a string"};
    }
    const std::string host = req["host"].get<std::string>();
    if (!isValidHost(host)) {
        return Error{ErrorCode::InvalidArgument, "host is empty or contains invalid characters"};
    }

    std::uint16_t port = kDefaultPort;
    if (req.contains("port")) {
        if (!req["port"].is_number_integer()) {
            return Error{ErrorCode::InvalidArgument, "port must be an integer"};
        }
        const auto portVal = req["port"].get<std::int64_t>();
        if (portVal <= 0 || portVal > 65535) {
            return Error{ErrorCode::InvalidArgument, "port must be between 1 and 65535"};
        }
        port = static_cast<std::uint16_t>(portVal);
    }

    std::string role = "writer";
    if (req.contains("role")) {
        if (!req["role"].is_string()) {
            return Error{ErrorCode::InvalidArgument, "role must be a string"};
        }
        role = req["role"].get<std::string>();
        if (!isValidRole(role)) {
            return Error{ErrorCode::InvalidArgument, "role must be 'writer' or 'reader'"};
        }
    }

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
        if (!req["epoch"].is_number_integer()) {
            return Error{ErrorCode::InvalidArgument, "epoch must be a positive integer"};
        }
        const auto epochVal = req["epoch"].get<std::int64_t>();
        if (epochVal <= 0) {
            return Error{ErrorCode::InvalidArgument, "epoch must be positive"};
        }
        epoch = static_cast<std::uint64_t>(epochVal);
    }

    auto nonceBytesRes = generateRandomBytes16();
    if (!nonceBytesRes) {
        return nonceBytesRes.error();
    }
    const std::string nonceHex = hexEncode(nonceBytesRes.value());
    const std::int64_t expiresAtUnixSec = nowUnixSec() + ttlSec;

    const std::string signInput = canonicalInviteSignPayload(
        corpusId, epoch, role, state.localNodeId, state.localPublicKeyPem, nonceHex,
        expiresAtUnixSec, host, port, mailboxUrl);
    auto sigHexRes = signEd25519Hex(state.localPrivateKeyPem, signInput);
    if (!sigHexRes) {
        return sigHexRes.error();
    }
    const std::string& sigHex = sigHexRes.value();

    const nlohmann::json tokenObj{
        {"v", kProtocolVersion},
        {"corpusId", corpusId},
        {"epoch", epoch},
        {"role", role},
        {"inviterNodeId", state.localNodeId},
        {"inviterPubKey", state.localPublicKeyPem},
        {"nonceHex", nonceHex},
        {"expiresAtUnixSec", expiresAtUnixSec},
        {"sig", sigHex},
    };
    const std::string token = base64UrlEncode(tokenObj.dump());

    const std::string authority = (host.find(':') != std::string::npos)
                                      ? ("[" + host + "]:" + std::to_string(port))
                                      : (host + ":" + std::to_string(port));
    std::string uri = "yams://" + authority + "?corpus=" + urlEncode(corpusId) +
                      "&epoch=" + std::to_string(epoch) + "&role=" + urlEncode(role) +
                      "&node=" + urlEncode(state.localNodeId) + "&nonce=" + nonceHex +
                      "&exp=" + std::to_string(expiresAtUnixSec) + "&token=" + urlEncode(token);
    if (!mailboxUrl.empty()) {
        uri += "&mailbox=" + urlEncode(mailboxUrl);
    }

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
    auto req = nlohmann::json::parse(requestJson, nullptr, false);
    if (req.is_discarded() || !req.is_object()) {
        return Error{ErrorCode::InvalidArgument, "request_json must be a valid JSON object"};
    }

    if (!req.contains("uri") || !req["uri"].is_string() || req["uri"].get<std::string>().empty()) {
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

    auto parsedRes = parseInviteUri(uri);
    if (!parsedRes) {
        return parsedRes.error();
    }
    const auto& parsed = parsedRes.value();

    const std::int64_t now = nowUnixSec();
    if (parsed.expiresAtUnixSec < now) {
        return Error{ErrorCode::InvalidArgument, "invite URI has expired"};
    }

    std::lock_guard<std::mutex> lock(mutex_);
    auto stateRes = loadOrInitState(statePath_);
    if (!stateRes) {
        return stateRes.error();
    }
    auto state = std::move(stateRes).value();

    const std::string sasCode =
        deriveSasCode(parsed.corpusId, parsed.epoch, parsed.role, parsed.peerNodeId,
                      parsed.nonceHex + "|" + parsed.inviterPubKey,
                      state.localNodeId + "|" + state.localPublicKeyPem);

    const bool shouldConfirm = confirmOpt.has_value() ? *confirmOpt : confirmedSasOpt.has_value();

    bool enrolled = false;
    if (shouldConfirm) {
        if (!confirmedSasOpt.has_value() || *confirmedSasOpt != sasCode) {
            return Error{ErrorCode::InvalidArgument,
                         "matching confirmedSas is required to enroll peer"};
        }
        // Per-device single-use replay check; cross-device single-use enforcement requires
        // validating the nonce against the inviter's InviteRegistry during handshake.
        if (state.usedNonces.contains(parsed.nonceHex)) {
            return Error{ErrorCode::InvalidArgument, "invite nonce has already been used"};
        }
        if (auto it = state.issuedInvites.find(parsed.nonceHex);
            it != state.issuedInvites.end() && it->second.used) {
            return Error{ErrorCode::InvalidArgument, "invite nonce has already been consumed"};
        }

        PeerRecord peer;
        peer.nodeId = parsed.peerNodeId;
        peer.publicKeyPem = parsed.inviterPubKey;
        peer.role = parsed.role;
        peer.host = parsed.host;
        peer.port = parsed.port;
        peer.corpusId = parsed.corpusId;
        peer.epoch = parsed.epoch;
        peer.mailboxUrl = parsed.mailboxUrl;
        peer.enrolledAtUnixSec = now;
        peer.revoked = false;
        peer.revokedAfterCounter = 0;

        state.peers[peer.nodeId] = std::move(peer);
        state.usedNonces.insert(parsed.nonceHex);
        if (auto it = state.issuedInvites.find(parsed.nonceHex); it != state.issuedInvites.end()) {
            it->second.used = true;
        }
        if (state.corpusId == "default" || state.corpusId.empty()) {
            state.corpusId = parsed.corpusId;
            state.epoch = parsed.epoch;
        }

        if (auto saved = saveState(statePath_, state); !saved) {
            return saved.error();
        }
        enrolled = true;
    }

    nlohmann::json out{
        {"enrolled", enrolled}, {"peerNodeId", parsed.peerNodeId}, {"role", parsed.role},
        {"sasCode", sasCode},   {"corpusId", parsed.corpusId},     {"epoch", parsed.epoch},
    };
    return out.dump();
}

Result<std::string> MobileSyncStore::revokePeerJson(std::string_view requestJson) {
    auto req = nlohmann::json::parse(requestJson, nullptr, false);
    if (req.is_discarded() || !req.is_object()) {
        return Error{ErrorCode::InvalidArgument, "request_json must be a valid JSON object"};
    }

    if (!req.contains("nodeId") || !req["nodeId"].is_string() ||
        req["nodeId"].get<std::string>().empty()) {
        return Error{ErrorCode::InvalidArgument,
                     "nodeId is required and must be a non-empty string"};
    }
    const std::string nodeId = req["nodeId"].get<std::string>();

    std::uint64_t revokedAfterCounter = 0;
    if (req.contains("revokedAfterCounter")) {
        if (!req["revokedAfterCounter"].is_number_integer()) {
            return Error{ErrorCode::InvalidArgument,
                         "revokedAfterCounter must be a non-negative integer"};
        }
        const auto val = req["revokedAfterCounter"].get<std::int64_t>();
        if (val < 0) {
            return Error{ErrorCode::InvalidArgument,
                         "revokedAfterCounter must be a non-negative integer"};
        }
        revokedAfterCounter = static_cast<std::uint64_t>(val);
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
    auto req = nlohmann::json::parse(requestJson, nullptr, false);
    if (req.is_discarded() || !req.is_object()) {
        return Error{ErrorCode::InvalidArgument, "request_json must be a valid JSON object"};
    }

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
