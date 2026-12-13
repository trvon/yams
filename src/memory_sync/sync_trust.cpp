// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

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

#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/rand.h>

namespace yams::memory_sync {
namespace {

struct PkeyDeleter {
    void operator()(EVP_PKEY* key) const noexcept { EVP_PKEY_free(key); }
};
using Pkey = std::shared_ptr<EVP_PKEY>;

constexpr std::size_t kMaxPemBytes = std::size_t{64} * 1024;
constexpr std::size_t kMaxTokenBytes = std::size_t{16} * 1024;
constexpr std::size_t kMaxTrustedPeers = 8192;

int rejectEncryptedPem(char* buffer, int size, int readWrite, void* userData) {
    (void)buffer;
    (void)size;
    (void)readWrite;
    (void)userData;
    return 0;
}

Pkey readPublicKey(std::string_view pem) {
    if (pem.empty() || pem.size() > kMaxPemBytes) {
        return {};
    }
    BIO* rawBio = BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size()));
    if (rawBio == nullptr) {
        return {};
    }
    std::unique_ptr<BIO, decltype(&BIO_free)> bio(rawBio, BIO_free);
    Pkey key(PEM_read_bio_PUBKEY(bio.get(), nullptr, nullptr, nullptr), PkeyDeleter{});
    if (!key || EVP_PKEY_base_id(key.get()) != EVP_PKEY_ED25519) {
        return {};
    }
    return key;
}

Pkey readPrivateKey(std::string_view pem) {
    if (pem.empty() || pem.size() > kMaxPemBytes) {
        return {};
    }
    BIO* rawBio = BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size()));
    if (rawBio == nullptr) {
        return {};
    }
    std::unique_ptr<BIO, decltype(&BIO_free)> bio(rawBio, BIO_free);
    Pkey key(PEM_read_bio_PrivateKey(bio.get(), nullptr, rejectEncryptedPem, nullptr),
             PkeyDeleter{});
    if (!key || EVP_PKEY_base_id(key.get()) != EVP_PKEY_ED25519) {
        return {};
    }
    return key;
}

std::optional<std::array<unsigned char, 32>> extractRawPublicKey(EVP_PKEY* key) {
    if (key == nullptr) {
        return std::nullopt;
    }
    std::array<unsigned char, 32> raw{};
    std::size_t rawLen = raw.size();
    if (EVP_PKEY_get_raw_public_key(key, raw.data(), &rawLen) != 1 || rawLen != raw.size()) {
        return std::nullopt;
    }
    return raw;
}

std::string hexEncode(std::span<const unsigned char> bytes) {
    const auto hexDigit = [](unsigned char nibble) {
        return static_cast<char>(nibble < 10 ? '0' + nibble : 'a' + (nibble - 10));
    };
    std::string encoded;
    encoded.reserve(bytes.size() * 2);
    for (const auto byte : bytes) {
        encoded.push_back(hexDigit(byte >> 4));
        encoded.push_back(hexDigit(byte & 0x0f));
    }
    return encoded;
}

std::optional<std::vector<unsigned char>> hexDecode(std::string_view encoded) {
    if (encoded.size() % 2 != 0) {
        return std::nullopt;
    }
    const auto nibble = [](unsigned char ch) -> int {
        if (ch >= '0' && ch <= '9') {
            return ch - '0';
        }
        if (ch >= 'a' && ch <= 'f') {
            return ch - 'a' + 10;
        }
        return -1;
    };
    std::vector<unsigned char> decoded;
    decoded.reserve(encoded.size() / 2);
    for (std::size_t i = 0; i < encoded.size(); i += 2) {
        const int high = nibble(static_cast<unsigned char>(encoded[i]));
        const int low = nibble(static_cast<unsigned char>(encoded[i + 1]));
        if (high < 0 || low < 0) {
            return std::nullopt;
        }
        decoded.push_back(static_cast<unsigned char>((high << 4) | low));
    }
    return decoded;
}

std::string base64UrlEncode(std::string_view input) {
    static constexpr char kTable[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    std::string out;
    out.reserve(((input.size() + 2) / 3) * 4);
    std::size_t i = 0;
    while (i + 3 <= input.size()) {
        const std::uint32_t triple =
            (static_cast<std::uint32_t>(static_cast<unsigned char>(input[i])) << 16) |
            (static_cast<std::uint32_t>(static_cast<unsigned char>(input[i + 1])) << 8) |
            static_cast<std::uint32_t>(static_cast<unsigned char>(input[i + 2]));
        out.push_back(kTable[(triple >> 18) & 0x3f]);
        out.push_back(kTable[(triple >> 12) & 0x3f]);
        out.push_back(kTable[(triple >> 6) & 0x3f]);
        out.push_back(kTable[triple & 0x3f]);
        i += 3;
    }
    const std::size_t rem = input.size() - i;
    if (rem == 1) {
        const std::uint32_t byte0 = static_cast<unsigned char>(input[i]);
        out.push_back(kTable[(byte0 >> 2) & 0x3f]);
        out.push_back(kTable[(byte0 & 0x03) << 4]);
    } else if (rem == 2) {
        const std::uint32_t pair =
            (static_cast<std::uint32_t>(static_cast<unsigned char>(input[i])) << 8) |
            static_cast<std::uint32_t>(static_cast<unsigned char>(input[i + 1]));
        out.push_back(kTable[(pair >> 10) & 0x3f]);
        out.push_back(kTable[(pair >> 4) & 0x3f]);
        out.push_back(kTable[(pair & 0x0f) << 2]);
    }
    return out;
}

std::optional<std::string> base64UrlDecode(std::string_view encoded) {
    if (encoded.empty() || encoded.size() % 4 == 1) {
        return std::nullopt;
    }
    const auto decodeChar = [](unsigned char ch) -> int {
        if (ch >= 'A' && ch <= 'Z') {
            return ch - 'A';
        }
        if (ch >= 'a' && ch <= 'z') {
            return ch - 'a' + 26;
        }
        if (ch >= '0' && ch <= '9') {
            return ch - '0' + 52;
        }
        if (ch == '-') {
            return 62;
        }
        if (ch == '_') {
            return 63;
        }
        return -1;
    };

    std::string out;
    out.reserve((encoded.size() / 4) * 3 + 2);
    std::size_t i = 0;
    while (i + 4 <= encoded.size()) {
        const int v0 = decodeChar(static_cast<unsigned char>(encoded[i]));
        const int v1 = decodeChar(static_cast<unsigned char>(encoded[i + 1]));
        const int v2 = decodeChar(static_cast<unsigned char>(encoded[i + 2]));
        const int v3 = decodeChar(static_cast<unsigned char>(encoded[i + 3]));
        if (v0 < 0 || v1 < 0 || v2 < 0 || v3 < 0) {
            return std::nullopt;
        }
        const std::uint32_t triple =
            (static_cast<std::uint32_t>(v0) << 18) | (static_cast<std::uint32_t>(v1) << 12) |
            (static_cast<std::uint32_t>(v2) << 6) | static_cast<std::uint32_t>(v3);
        out.push_back(static_cast<char>((triple >> 16) & 0xff));
        out.push_back(static_cast<char>((triple >> 8) & 0xff));
        out.push_back(static_cast<char>(triple & 0xff));
        i += 4;
    }
    const std::size_t rem = encoded.size() - i;
    if (rem == 2) {
        const int v0 = decodeChar(static_cast<unsigned char>(encoded[i]));
        const int v1 = decodeChar(static_cast<unsigned char>(encoded[i + 1]));
        if (v0 < 0 || v1 < 0 || (v1 & 0x0f) != 0) {
            return std::nullopt;
        }
        out.push_back(static_cast<char>((v0 << 2) | (v1 >> 4)));
    } else if (rem == 3) {
        const int v0 = decodeChar(static_cast<unsigned char>(encoded[i]));
        const int v1 = decodeChar(static_cast<unsigned char>(encoded[i + 1]));
        const int v2 = decodeChar(static_cast<unsigned char>(encoded[i + 2]));
        if (v0 < 0 || v1 < 0 || v2 < 0 || (v2 & 0x03) != 0) {
            return std::nullopt;
        }
        const std::uint32_t combined = (static_cast<std::uint32_t>(v0) << 12) |
                                       (static_cast<std::uint32_t>(v1) << 6) |
                                       static_cast<std::uint32_t>(v2);
        out.push_back(static_cast<char>((combined >> 10) & 0xff));
        out.push_back(static_cast<char>((combined >> 2) & 0xff));
    }
    return out;
}

Result<std::string> signEd25519(EVP_PKEY* privateKey, std::string_view payload) {
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> ctx(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    if (!ctx || EVP_DigestSignInit(ctx.get(), nullptr, nullptr, nullptr, privateKey) != 1) {
        return Error{ErrorCode::InternalError, "failed to initialize Ed25519 signing"};
    }
    std::size_t sigLen = 0;
    if (EVP_DigestSign(ctx.get(), nullptr, &sigLen,
                       reinterpret_cast<const unsigned char*>(payload.data()),
                       payload.size()) != 1 ||
        sigLen != 64) {
        return Error{ErrorCode::InternalError, "failed to size Ed25519 signature"};
    }
    std::array<unsigned char, 64> sig{};
    if (EVP_DigestSign(ctx.get(), sig.data(), &sigLen,
                       reinterpret_cast<const unsigned char*>(payload.data()),
                       payload.size()) != 1 ||
        sigLen != 64) {
        return Error{ErrorCode::InternalError, "failed to sign Ed25519 payload"};
    }
    return hexEncode(sig);
}

bool verifyEd25519(EVP_PKEY* publicKey, std::string_view payload, std::string_view sigHex) {
    const auto sig = hexDecode(sigHex);
    if (!sig || sig->size() != 64) {
        return false;
    }
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> ctx(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    return ctx && EVP_DigestVerifyInit(ctx.get(), nullptr, nullptr, nullptr, publicKey) == 1 &&
           EVP_DigestVerify(ctx.get(), sig->data(), sig->size(),
                            reinterpret_cast<const unsigned char*>(payload.data()),
                            payload.size()) == 1;
}

bool isValidUtf8(std::string_view input) noexcept {
    std::size_t i = 0;
    const std::size_t n = input.size();
    while (i < n) {
        const auto c0 = static_cast<unsigned char>(input[i]);
        if (c0 < 0x80) {
            ++i;
            continue;
        }
        if ((c0 & 0xE0) == 0xC0) {
            if (i + 1 >= n || c0 < 0xC2) {
                return false;
            }
            const auto c1 = static_cast<unsigned char>(input[i + 1]);
            if ((c1 & 0xC0) != 0x80) {
                return false;
            }
            i += 2;
            continue;
        }
        if ((c0 & 0xF0) == 0xE0) {
            if (i + 2 >= n) {
                return false;
            }
            const auto c1 = static_cast<unsigned char>(input[i + 1]);
            const auto c2 = static_cast<unsigned char>(input[i + 2]);
            if ((c1 & 0xC0) != 0x80 || (c2 & 0xC0) != 0x80) {
                return false;
            }
            if (c0 == 0xE0 && c1 < 0xA0) {
                return false;
            }
            if (c0 == 0xED && c1 >= 0xA0) {
                return false; // UTF-16 surrogate halves are invalid UTF-8
            }
            i += 3;
            continue;
        }
        if ((c0 & 0xF8) == 0xF0) {
            if (i + 3 >= n || c0 > 0xF4) {
                return false;
            }
            const auto c1 = static_cast<unsigned char>(input[i + 1]);
            const auto c2 = static_cast<unsigned char>(input[i + 2]);
            const auto c3 = static_cast<unsigned char>(input[i + 3]);
            if ((c1 & 0xC0) != 0x80 || (c2 & 0xC0) != 0x80 || (c3 & 0xC0) != 0x80) {
                return false;
            }
            if (c0 == 0xF0 && c1 < 0x90) {
                return false;
            }
            if (c0 == 0xF4 && c1 > 0x8F) {
                return false;
            }
            i += 4;
            continue;
        }
        return false;
    }
    return true;
}

} // namespace

std::string SyncInviteToken::canonicalPayload() const {
    const std::string nonceHex =
        hexEncode(std::span<const unsigned char>(nonce.data(), nonce.size()));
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
    if (!isValidUtf8(corpusId) || !isValidUtf8(inviterNodeId) || !isValidUtf8(inviterPubKey) ||
        !isValidUtf8(signatureHex)) {
        return Error{ErrorCode::InvalidArgument, "invite token contains invalid UTF-8"};
    }
    const std::string nonceHex =
        hexEncode(std::span<const unsigned char>(nonce.data(), nonce.size()));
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
    return std::string(kWirePrefix) + base64UrlEncode(dumped);
}

Result<SyncInviteToken> SyncInviteToken::fromTokenString(std::string_view encoded) {
    if (!encoded.starts_with(kWirePrefix) || encoded.size() > kMaxTokenBytes * 2) {
        return Error{ErrorCode::InvalidData, "invite token has invalid prefix or size"};
    }
    const auto decoded = base64UrlDecode(encoded.substr(kWirePrefix.size()));
    if (!decoded || decoded->size() > kMaxTokenBytes) {
        return Error{ErrorCode::InvalidData, "invite token base64url payload is malformed"};
    }
    try {
        const auto json = nlohmann::json::parse(*decoded);
        if (!json.is_object()) {
            return Error{ErrorCode::InvalidData, "invite token payload must be a JSON object"};
        }
        SyncInviteToken token;
        token.version = json.at("v").get<std::uint32_t>();
        if (token.version != kCurrentVersion) {
            return Error{ErrorCode::InvalidData, "unsupported invite token version"};
        }
        token.corpusId = json.at("corpus_id").get<std::string>();
        token.epoch = json.at("epoch").get<std::uint64_t>();
        const auto parsedRole = parseSyncRole(json.at("role").get<std::string>());
        if (!parsedRole) {
            return Error{ErrorCode::InvalidData, "invite token has unknown role"};
        }
        token.role = *parsedRole;
        token.inviterNodeId = json.at("inviter_node_id").get<std::string>();
        token.inviterPubKey = json.at("inviter_pub_key").get<std::string>();
        token.expiresAtUnixSec = json.at("expires_at").get<std::int64_t>();
        const auto nonceBytes = hexDecode(json.at("nonce").get<std::string>());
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
        if (!isValidUtf8(corpusId) || !isValidUtf8(inviterNodeId) || !isValidUtf8(inviterPubKey) ||
            !isValidUtf8(signatureHex)) {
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
    if (!isValidUtf8(token.corpusId) || !isValidUtf8(token.inviterNodeId) ||
        !isValidUtf8(token.inviterPubKey) || !isValidUtf8(joinerPubKeyPem)) {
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
        nlohmann::json::array(
            {"yams-sync-sas-v1", token.corpusId, token.epoch,
             std::string(syncRoleToString(token.role)), token.inviterNodeId, hexEncode(*inviterRaw),
             hexEncode(std::span<const unsigned char>(token.nonce.data(), token.nonce.size())),
             hexEncode(*joinerRaw)})
            .dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);

    std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
    unsigned int digestLen = 0;
    if (EVP_Digest(transcript.data(), transcript.size(), digest.data(), &digestLen, EVP_sha256(),
                   nullptr) != 1 ||
        digestLen < 4) {
        return Error{ErrorCode::InternalError, "failed to hash SAS confirmation transcript"};
    }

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

    if (!isValidUtf8(corpusId_) || !isValidUtf8(inviterNodeId)) {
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
        if (!json.is_object() ||
            json.at("schema_version").get<std::uint32_t>() != kJsonSchemaVersion) {
            return Error{ErrorCode::InvalidData, "unsupported runtime trust store schema version"};
        }
        const auto& peersJson = json.at("peers");
        if (!peersJson.is_array() || peersJson.size() > kMaxTrustedPeers) {
            return Error{ErrorCode::InvalidData,
                         "runtime trust store peers array is invalid or oversized"};
        }
        RuntimeTrustStore store;
        for (const auto& entry : peersJson) {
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
            if (entry.value("revoked", false)) {
                const auto revokedAfter = entry.value("revoked_after_counter", std::uint64_t{0});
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

Result<RuntimeTrustStore> RuntimeTrustStore::fromJsonString(std::string_view jsonText) {
    try {
        return fromJson(nlohmann::json::parse(jsonText));
    } catch (const std::exception&) {
        return Error{ErrorCode::InvalidData, "runtime trust store JSON text is malformed"};
    }
}

} // namespace yams::memory_sync
