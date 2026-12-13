// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#include <yams/storage/sealed_backend.h>

#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/kdf.h>
#include <openssl/params.h>
#include <openssl/rand.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <limits>
#include <mutex>
#include <unordered_map>
#include <utility>

namespace yams::storage {
namespace {

inline void writeBE32(std::uint8_t* dst, std::uint32_t v) noexcept {
    dst[0] = static_cast<std::uint8_t>((v >> 24) & 0xffu);
    dst[1] = static_cast<std::uint8_t>((v >> 16) & 0xffu);
    dst[2] = static_cast<std::uint8_t>((v >> 8) & 0xffu);
    dst[3] = static_cast<std::uint8_t>(v & 0xffu);
}

inline std::uint32_t readBE32(const std::uint8_t* src) noexcept {
    return (static_cast<std::uint32_t>(src[0]) << 24) | (static_cast<std::uint32_t>(src[1]) << 16) |
           (static_cast<std::uint32_t>(src[2]) << 8) | static_cast<std::uint32_t>(src[3]);
}

std::string opensslError() {
    const unsigned long err = ERR_get_error();
    if (err == 0) {
        return "unknown OpenSSL error";
    }
    char buf[256]{};
    ERR_error_string_n(err, buf, sizeof(buf));
    return std::string(buf);
}

// URL-safe Base64 (RFC 4648 Section 5) without padding.
std::string base64UrlEncode(std::span<const std::uint8_t> in) {
    static constexpr char kTable[] =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    std::string out;
    out.reserve((in.size() * 4 + 2) / 3);

    std::size_t i = 0;
    while (i + 3 <= in.size()) {
        const std::uint32_t v = (static_cast<std::uint32_t>(in[i]) << 16) |
                                (static_cast<std::uint32_t>(in[i + 1]) << 8) |
                                static_cast<std::uint32_t>(in[i + 2]);
        out.push_back(kTable[(v >> 18) & 0x3fu]);
        out.push_back(kTable[(v >> 12) & 0x3fu]);
        out.push_back(kTable[(v >> 6) & 0x3fu]);
        out.push_back(kTable[v & 0x3fu]);
        i += 3;
    }

    const std::size_t rem = in.size() - i;
    if (rem == 1) {
        const std::uint32_t v = static_cast<std::uint32_t>(in[i]) << 16;
        out.push_back(kTable[(v >> 18) & 0x3fu]);
        out.push_back(kTable[(v >> 12) & 0x3fu]);
    } else if (rem == 2) {
        const std::uint32_t v = (static_cast<std::uint32_t>(in[i]) << 16) |
                                (static_cast<std::uint32_t>(in[i + 1]) << 8);
        out.push_back(kTable[(v >> 18) & 0x3fu]);
        out.push_back(kTable[(v >> 12) & 0x3fu]);
        out.push_back(kTable[(v >> 6) & 0x3fu]);
    }
    return out;
}

Result<std::vector<std::uint8_t>> base64UrlDecode(std::string_view in) {
    auto decodeChar = [](char c) -> int {
        if (c >= 'A' && c <= 'Z') {
            return c - 'A';
        }
        if (c >= 'a' && c <= 'z') {
            return 26 + (c - 'a');
        }
        if (c >= '0' && c <= '9') {
            return 52 + (c - '0');
        }
        if (c == '-') {
            return 62;
        }
        if (c == '_') {
            return 63;
        }
        return -1;
    };

    if (in.size() % 4 == 1) {
        return Error{ErrorCode::InvalidData, "invalid base64url length"};
    }

    std::vector<std::uint8_t> out;
    out.reserve((in.size() * 3) / 4);

    std::size_t i = 0;
    while (i + 4 <= in.size()) {
        const int a = decodeChar(in[i]);
        const int b = decodeChar(in[i + 1]);
        const int c = decodeChar(in[i + 2]);
        const int d = decodeChar(in[i + 3]);
        if (a < 0 || b < 0 || c < 0 || d < 0) {
            return Error{ErrorCode::InvalidData, "invalid base64url character"};
        }
        const std::uint32_t v =
            (static_cast<std::uint32_t>(a) << 18) | (static_cast<std::uint32_t>(b) << 12) |
            (static_cast<std::uint32_t>(c) << 6) | static_cast<std::uint32_t>(d);
        out.push_back(static_cast<std::uint8_t>((v >> 16) & 0xffu));
        out.push_back(static_cast<std::uint8_t>((v >> 8) & 0xffu));
        out.push_back(static_cast<std::uint8_t>(v & 0xffu));
        i += 4;
    }

    const std::size_t rem = in.size() - i;
    if (rem == 2) {
        const int a = decodeChar(in[i]);
        const int b = decodeChar(in[i + 1]);
        if (a < 0 || b < 0) {
            return Error{ErrorCode::InvalidData, "invalid base64url character"};
        }
        if ((b & 0x0f) != 0) {
            return Error{ErrorCode::InvalidData, "non-zero base64url trailing bits"};
        }
        const std::uint32_t v =
            (static_cast<std::uint32_t>(a) << 18) | (static_cast<std::uint32_t>(b) << 12);
        out.push_back(static_cast<std::uint8_t>((v >> 16) & 0xffu));
    } else if (rem == 3) {
        const int a = decodeChar(in[i]);
        const int b = decodeChar(in[i + 1]);
        const int c = decodeChar(in[i + 2]);
        if (a < 0 || b < 0 || c < 0) {
            return Error{ErrorCode::InvalidData, "invalid base64url character"};
        }
        if ((c & 0x03) != 0) {
            return Error{ErrorCode::InvalidData, "non-zero base64url trailing bits"};
        }
        const std::uint32_t v = (static_cast<std::uint32_t>(a) << 18) |
                                (static_cast<std::uint32_t>(b) << 12) |
                                (static_cast<std::uint32_t>(c) << 6);
        out.push_back(static_cast<std::uint8_t>((v >> 16) & 0xffu));
        out.push_back(static_cast<std::uint8_t>((v >> 8) & 0xffu));
    }
    return out;
}

Result<std::array<std::uint8_t, 32>> hkdfExpand32(const std::array<std::uint8_t, 32>& prk,
                                                  std::span<const std::uint8_t> info) {
    std::array<std::uint8_t, 32> out{};
    EVP_KDF* kdf = EVP_KDF_fetch(nullptr, "HKDF", nullptr);
    if (!kdf) {
        return Error{ErrorCode::InternalError, "EVP_KDF_fetch(HKDF) failed: " + opensslError()};
    }
    EVP_KDF_CTX* kctx = EVP_KDF_CTX_new(kdf);
    EVP_KDF_free(kdf);
    if (!kctx) {
        return Error{ErrorCode::InternalError, "EVP_KDF_CTX_new failed"};
    }

    int mode = EVP_KDF_HKDF_MODE_EXPAND_ONLY;
    char digest[] = "SHA256";
    OSSL_PARAM params[] = {
        OSSL_PARAM_construct_int("mode", &mode),
        OSSL_PARAM_construct_utf8_string("digest", digest, 0),
        OSSL_PARAM_construct_octet_string("key", const_cast<std::uint8_t*>(prk.data()), prk.size()),
        OSSL_PARAM_construct_octet_string("info", const_cast<std::uint8_t*>(info.data()),
                                          info.size()),
        OSSL_PARAM_construct_end(),
    };

    const int ok = EVP_KDF_derive(kctx, out.data(), out.size(), params);
    EVP_KDF_CTX_free(kctx);
    if (ok != 1) {
        OPENSSL_cleanse(out.data(), out.size());
        return Error{ErrorCode::InternalError, "HKDF-Expand failed: " + opensslError()};
    }
    return out;
}

Result<std::array<std::uint8_t, 32>> hmacSha256(std::span<const std::uint8_t> key,
                                                std::span<const std::uint8_t> data) {
    std::array<std::uint8_t, 32> out{};
    unsigned int outLen = 0;
    if (!HMAC(EVP_sha256(), key.data(), static_cast<int>(key.size()), data.data(), data.size(),
              out.data(), &outLen) ||
        outLen != out.size()) {
        OPENSSL_cleanse(out.data(), out.size());
        return Error{ErrorCode::InternalError, "HMAC-SHA256 failed: " + opensslError()};
    }
    return out;
}

class Aes256Siv {
public:
    explicit Aes256Siv(const std::array<std::uint8_t, 64>& key) : key_(key) {
        cipher_ = EVP_CIPHER_fetch(nullptr, "AES-256-SIV", nullptr);
    }

    ~Aes256Siv() {
        OPENSSL_cleanse(key_.data(), key_.size());
        if (cipher_) {
            EVP_CIPHER_free(cipher_);
        }
    }

    Aes256Siv(const Aes256Siv&) = delete;
    Aes256Siv& operator=(const Aes256Siv&) = delete;

    [[nodiscard]] const std::array<std::uint8_t, 64>& rawKey() const noexcept { return key_; }

    Result<std::vector<std::uint8_t>> seal(std::span<const std::uint8_t> pt,
                                           std::span<const std::uint8_t> aad) const {
        if (!cipher_) {
            return Error{ErrorCode::InternalError, "AES-256-SIV cipher unavailable"};
        }
        EVP_CIPHER_CTX* ctx = EVP_CIPHER_CTX_new();
        if (!ctx) {
            return Error{ErrorCode::InternalError, "EVP_CIPHER_CTX_new failed"};
        }
        auto cleanup = [&]() { EVP_CIPHER_CTX_free(ctx); };

        if (EVP_EncryptInit_ex2(ctx, cipher_, key_.data(), nullptr, nullptr) != 1) {
            cleanup();
            return Error{ErrorCode::InternalError,
                         "AES-256-SIV EncryptInit failed: " + opensslError()};
        }
        int outLen = 0;
        if (!aad.empty()) {
            if (EVP_EncryptUpdate(ctx, nullptr, &outLen, aad.data(),
                                  static_cast<int>(aad.size())) != 1) {
                cleanup();
                return Error{ErrorCode::InternalError, "AES-256-SIV AAD failed: " + opensslError()};
            }
        }
        std::vector<std::uint8_t> out(16 + pt.size());
        int ctLen = 0;
        if (EVP_EncryptUpdate(ctx, out.data() + 16, &ctLen, pt.data(),
                              static_cast<int>(pt.size())) != 1) {
            cleanup();
            return Error{ErrorCode::InternalError,
                         "AES-256-SIV EncryptUpdate failed: " + opensslError()};
        }
        int finLen = 0;
        if (EVP_EncryptFinal_ex(ctx, out.data() + 16 + ctLen, &finLen) != 1) {
            cleanup();
            return Error{ErrorCode::InternalError,
                         "AES-256-SIV EncryptFinal failed: " + opensslError()};
        }
        if (EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_AEAD_GET_TAG, 16, out.data()) != 1) {
            cleanup();
            return Error{ErrorCode::InternalError, "AES-256-SIV GET_TAG failed: " + opensslError()};
        }
        cleanup();
        out.resize(16 + static_cast<std::size_t>(ctLen + finLen));
        return out;
    }

    Result<std::vector<std::uint8_t>> unseal(std::span<const std::uint8_t> sealed,
                                             std::span<const std::uint8_t> aad) const {
        if (!cipher_) {
            return Error{ErrorCode::InternalError, "AES-256-SIV cipher unavailable"};
        }
        if (sealed.size() < 16) {
            return Error{ErrorCode::InvalidData, "AES-256-SIV ciphertext too short"};
        }
        EVP_CIPHER_CTX* ctx = EVP_CIPHER_CTX_new();
        if (!ctx) {
            return Error{ErrorCode::InternalError, "EVP_CIPHER_CTX_new failed"};
        }
        auto cleanup = [&]() { EVP_CIPHER_CTX_free(ctx); };

        if (EVP_DecryptInit_ex2(ctx, cipher_, key_.data(), nullptr, nullptr) != 1) {
            cleanup();
            return Error{ErrorCode::InternalError,
                         "AES-256-SIV DecryptInit failed: " + opensslError()};
        }
        if (EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_AEAD_SET_TAG, 16,
                                const_cast<std::uint8_t*>(sealed.data())) != 1) {
            cleanup();
            return Error{ErrorCode::InternalError, "AES-256-SIV SET_TAG failed: " + opensslError()};
        }
        int outLen = 0;
        if (!aad.empty()) {
            if (EVP_DecryptUpdate(ctx, nullptr, &outLen, aad.data(),
                                  static_cast<int>(aad.size())) != 1) {
                cleanup();
                return Error{ErrorCode::InvalidData, "AES-256-SIV Decrypt AAD failed"};
            }
        }
        const std::size_t ctSize = sealed.size() - 16;
        std::vector<std::uint8_t> pt(ctSize);
        int ptLen = 0;
        if (EVP_DecryptUpdate(ctx, pt.data(), &ptLen, sealed.data() + 16,
                              static_cast<int>(ctSize)) != 1) {
            cleanup();
            return Error{ErrorCode::InvalidData, "AES-256-SIV authentication failed"};
        }
        int finLen = 0;
        if (EVP_DecryptFinal_ex(ctx, pt.data() + ptLen, &finLen) != 1) {
            cleanup();
            return Error{ErrorCode::InvalidData, "AES-256-SIV authentication failed"};
        }
        cleanup();
        pt.resize(static_cast<std::size_t>(ptLen + finLen));
        return pt;
    }

private:
    std::array<std::uint8_t, 64> key_{};
    EVP_CIPHER* cipher_{nullptr};
};

Result<std::vector<std::uint8_t>> chachaSeal(const std::array<std::uint8_t, 32>& key,
                                             const std::array<std::uint8_t, 12>& nonce,
                                             std::span<const std::uint8_t> aad,
                                             std::span<const std::uint8_t> pt) {
    EVP_CIPHER_CTX* ctx = EVP_CIPHER_CTX_new();
    if (!ctx) {
        return Error{ErrorCode::InternalError, "EVP_CIPHER_CTX_new failed"};
    }
    auto cleanup = [&]() { EVP_CIPHER_CTX_free(ctx); };

    if (EVP_EncryptInit_ex(ctx, EVP_chacha20_poly1305(), nullptr, nullptr, nullptr) != 1 ||
        EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_AEAD_SET_IVLEN, 12, nullptr) != 1 ||
        EVP_EncryptInit_ex(ctx, nullptr, nullptr, key.data(), nonce.data()) != 1) {
        cleanup();
        return Error{ErrorCode::InternalError, "ChaCha20-Poly1305 init failed: " + opensslError()};
    }
    int outLen = 0;
    if (!aad.empty()) {
        if (EVP_EncryptUpdate(ctx, nullptr, &outLen, aad.data(), static_cast<int>(aad.size())) !=
            1) {
            cleanup();
            return Error{ErrorCode::InternalError, "ChaCha20-Poly1305 AAD failed"};
        }
    }
    std::vector<std::uint8_t> out(pt.size() + 16);
    int ctLen = 0;
    if (!pt.empty()) {
        if (EVP_EncryptUpdate(ctx, out.data(), &ctLen, pt.data(), static_cast<int>(pt.size())) !=
            1) {
            cleanup();
            return Error{ErrorCode::InternalError, "ChaCha20-Poly1305 EncryptUpdate failed"};
        }
    }
    int finLen = 0;
    if (EVP_EncryptFinal_ex(ctx, out.data() + ctLen, &finLen) != 1) {
        cleanup();
        return Error{ErrorCode::InternalError, "ChaCha20-Poly1305 EncryptFinal failed"};
    }
    if (EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_AEAD_GET_TAG, 16, out.data() + ctLen + finLen) != 1) {
        cleanup();
        return Error{ErrorCode::InternalError, "ChaCha20-Poly1305 GET_TAG failed"};
    }
    cleanup();
    out.resize(static_cast<std::size_t>(ctLen + finLen + 16));
    return out;
}

Result<std::vector<std::uint8_t>> chachaUnseal(const std::array<std::uint8_t, 32>& key,
                                               const std::array<std::uint8_t, 12>& nonce,
                                               std::span<const std::uint8_t> aad,
                                               std::span<const std::uint8_t> ctWithTag) {
    if (ctWithTag.size() < 16) {
        return Error{ErrorCode::InvalidData, "ChaCha20-Poly1305 ciphertext too short"};
    }
    const std::size_t ctSize = ctWithTag.size() - 16;

    EVP_CIPHER_CTX* ctx = EVP_CIPHER_CTX_new();
    if (!ctx) {
        return Error{ErrorCode::InternalError, "EVP_CIPHER_CTX_new failed"};
    }
    auto cleanup = [&]() { EVP_CIPHER_CTX_free(ctx); };

    if (EVP_DecryptInit_ex(ctx, EVP_chacha20_poly1305(), nullptr, nullptr, nullptr) != 1 ||
        EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_AEAD_SET_IVLEN, 12, nullptr) != 1 ||
        EVP_DecryptInit_ex(ctx, nullptr, nullptr, key.data(), nonce.data()) != 1) {
        cleanup();
        return Error{ErrorCode::InternalError, "ChaCha20-Poly1305 decrypt init failed"};
    }
    int outLen = 0;
    if (!aad.empty()) {
        if (EVP_DecryptUpdate(ctx, nullptr, &outLen, aad.data(), static_cast<int>(aad.size())) !=
            1) {
            cleanup();
            return Error{ErrorCode::InvalidData, "ChaCha20-Poly1305 decrypt AAD failed"};
        }
    }
    std::vector<std::uint8_t> pt(ctSize);
    int ptLen = 0;
    if (ctSize > 0) {
        if (EVP_DecryptUpdate(ctx, pt.data(), &ptLen, ctWithTag.data(), static_cast<int>(ctSize)) !=
            1) {
            cleanup();
            return Error{ErrorCode::InvalidData, "ChaCha20-Poly1305 DecryptUpdate failed"};
        }
    }
    if (EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_AEAD_SET_TAG, 16,
                            const_cast<std::uint8_t*>(ctWithTag.data() + ctSize)) != 1) {
        cleanup();
        return Error{ErrorCode::InvalidData, "ChaCha20-Poly1305 SET_TAG failed"};
    }
    int finLen = 0;
    if (EVP_DecryptFinal_ex(ctx, pt.data() + ptLen, &finLen) != 1) {
        cleanup();
        return Error{ErrorCode::InvalidData, "ChaCha20-Poly1305 authentication failed"};
    }
    cleanup();
    pt.resize(static_cast<std::size_t>(ptLen + finLen));
    return pt;
}

class ForwardSecureRatchet {
public:
    ForwardSecureRatchet(std::uint32_t epoch, const std::array<std::uint8_t, 32>& initialChainKey)
        : epoch_(epoch), chainKey_(initialChainKey) {}

    ~ForwardSecureRatchet() {
        OPENSSL_cleanse(chainKey_.data(), chainKey_.size());
        for (auto& [_, mk] : skippedKeys_) {
            OPENSSL_cleanse(mk.data(), mk.size());
        }
        skippedKeys_.clear();
    }

    ForwardSecureRatchet(const ForwardSecureRatchet&) = delete;
    ForwardSecureRatchet& operator=(const ForwardSecureRatchet&) = delete;

    [[nodiscard]] std::uint32_t epoch() const noexcept { return epoch_; }
    [[nodiscard]] std::uint32_t currentStep() const noexcept { return step_; }

    Result<std::pair<std::uint32_t, std::array<std::uint8_t, 32>>> nextWriteKey() {
        if (step_ == std::numeric_limits<std::uint32_t>::max()) {
            return Error{ErrorCode::ResourceExhausted, "ratchet step space exhausted"};
        }
        const std::uint32_t usedStep = step_;
        auto derived = deriveAndAdvance(usedStep);
        if (!derived) {
            return derived.error();
        }
        return std::make_pair(usedStep, derived.value());
    }

    Result<std::array<std::uint8_t, 32>> readKeyForStep(std::uint32_t targetStep) {
        if (auto it = skippedKeys_.find(targetStep); it != skippedKeys_.end()) {
            return it->second;
        }
        if (targetStep < step_) {
            return Error{ErrorCode::InvalidData, "ratchet step already retired (forward-secure)"};
        }
        constexpr std::uint32_t kMaxSkip = 4096;
        if (targetStep - step_ > kMaxSkip) {
            return Error{ErrorCode::InvalidData, "ratchet jump exceeds max skip window"};
        }
        while (step_ < targetStep) {
            const std::uint32_t s = step_;
            auto mk = deriveAndAdvance(s);
            if (!mk) {
                return mk.error();
            }
            skippedKeys_[s] = mk.value();
        }
        const std::uint32_t s = step_;
        auto mk = deriveAndAdvance(s);
        if (!mk) {
            return mk.error();
        }
        skippedKeys_[s] = mk.value();
        return mk.value();
    }

    void retireBelow(std::uint32_t minStep) {
        for (auto it = skippedKeys_.begin(); it != skippedKeys_.end();) {
            if (it->first < minStep) {
                OPENSSL_cleanse(it->second.data(), it->second.size());
                it = skippedKeys_.erase(it);
            } else {
                ++it;
            }
        }
    }

private:
    Result<std::array<std::uint8_t, 32>> deriveAndAdvance(std::uint32_t s) {
        std::array<std::uint8_t, 25> mkInfo{};
        std::memcpy(mkInfo.data(), "yams-sealed-mk-v1", 17);
        writeBE32(mkInfo.data() + 17, epoch_);
        writeBE32(mkInfo.data() + 21, s);

        std::array<std::uint8_t, 25> ckInfo{};
        std::memcpy(ckInfo.data(), "yams-sealed-ck-v1", 17);
        writeBE32(ckInfo.data() + 17, epoch_);
        writeBE32(ckInfo.data() + 21, s);

        auto mk = hkdfExpand32(chainKey_, mkInfo);
        if (!mk) {
            return mk.error();
        }
        auto nextCk = hkdfExpand32(chainKey_, ckInfo);
        if (!nextCk) {
            OPENSSL_cleanse(mk.value().data(), mk.value().size());
            return nextCk.error();
        }

        OPENSSL_cleanse(chainKey_.data(), chainKey_.size());
        chainKey_ = nextCk.value();
        OPENSSL_cleanse(nextCk.value().data(), nextCk.value().size());
        ++step_;
        return mk.value();
    }

    std::uint32_t epoch_{1};
    std::uint32_t step_{0};
    std::array<std::uint8_t, 32> chainKey_{};
    std::unordered_map<std::uint32_t, std::array<std::uint8_t, 32>> skippedKeys_;
};

bool isIndexKey(std::string_view key) noexcept {
    return key.starts_with("index/");
}

std::string compactedMapKey(std::uint32_t depth, std::string_view token) {
    std::string k;
    k.reserve(12 + token.size());
    k += std::to_string(depth);
    k.push_back(':');
    k.append(token);
    return k;
}

} // namespace

struct SealedBackend::Impl {
    std::shared_ptr<IStorageBackend> inner;
    Aes256Siv siv;
    std::string mailboxPrefix;
    mutable std::mutex writeMutex;
    ForwardSecureRatchet writeRatchet;
    mutable std::mutex readMutex;
    mutable ForwardSecureRatchet readRatchet;
    mutable std::mutex compactedMutex;
    mutable std::unordered_map<std::string, std::string> compactedSegments;

    Impl(std::shared_ptr<IStorageBackend> innerBackend, const SealedBackendConfig& config)
        : inner(std::move(innerBackend)), siv(config.nameKey),
          mailboxPrefix(base64UrlEncode(config.mailboxId) + "/"),
          writeRatchet(config.keyEpoch, config.initialChainKey),
          readRatchet(config.keyEpoch, config.initialChainKey) {}

    Result<std::vector<std::byte>> sealValue(std::string_view plaintextKey,
                                             std::string_view sealedKey,
                                             std::span<const std::byte> data) {
        if (data.size() > std::numeric_limits<std::uint32_t>::max()) {
            return Error{ErrorCode::InvalidArgument, "payload exceeds 4 GiB sealed header limit"};
        }
        const std::size_t floorBytes = isIndexKey(plaintextKey) ? kIndexFloorBytes : 0;
        const std::size_t paddedLen = SealedBackend::padmeLength(data.size(), floorBytes);

        std::uint32_t epoch = 0;
        std::uint32_t ratchetStep = 0;
        std::array<std::uint8_t, 32> mk{};
        {
            std::lock_guard lock(writeMutex);
            auto stepAndKey = writeRatchet.nextWriteKey();
            if (!stepAndKey) {
                return stepAndKey.error();
            }
            epoch = writeRatchet.epoch();
            ratchetStep = stepAndKey.value().first;
            mk = stepAndKey.value().second;
        }

        std::array<std::uint8_t, 12> nonce{};
        if (RAND_bytes(nonce.data(), static_cast<int>(nonce.size())) != 1) {
            OPENSSL_cleanse(mk.data(), mk.size());
            return Error{ErrorCode::InternalError, "RAND_bytes failed"};
        }

        std::array<std::uint8_t, kHeaderSize> header{};
        header[0] = kFormatVersion;
        writeBE32(header.data() + 1, epoch);
        writeBE32(header.data() + 5, ratchetStep);
        std::memcpy(header.data() + 9, nonce.data(), nonce.size());
        writeBE32(header.data() + 21, static_cast<std::uint32_t>(data.size()));

        std::vector<std::uint8_t> padded(paddedLen, 0);
        if (!data.empty()) {
            std::memcpy(padded.data(), data.data(), data.size());
        }

        std::vector<std::uint8_t> aad;
        aad.reserve(sealedKey.size() + kHeaderSize);
        aad.insert(aad.end(), sealedKey.begin(), sealedKey.end());
        aad.insert(aad.end(), header.begin(), header.end());

        auto ct = chachaSeal(mk, nonce, aad, padded);
        OPENSSL_cleanse(mk.data(), mk.size());
        OPENSSL_cleanse(padded.data(), padded.size());
        if (!ct) {
            return ct.error();
        }

        std::vector<std::byte> out(kHeaderSize + ct.value().size());
        std::memcpy(out.data(), header.data(), kHeaderSize);
        std::memcpy(out.data() + kHeaderSize, ct.value().data(), ct.value().size());
        return out;
    }

    Result<std::vector<std::byte>> unsealValue(std::string_view sealedKey,
                                               std::span<const std::byte> sealedData) const {
        if (sealedData.size() < kHeaderSize + 16) {
            return Error{ErrorCode::InvalidData, "sealed payload too short"};
        }
        const auto* raw = reinterpret_cast<const std::uint8_t*>(sealedData.data());
        if (raw[0] != kFormatVersion) {
            return Error{ErrorCode::InvalidData, "unsupported sealed format version"};
        }
        const std::uint32_t epoch = readBE32(raw + 1);
        const std::uint32_t ratchetStep = readBE32(raw + 5);
        std::array<std::uint8_t, 12> nonce{};
        std::memcpy(nonce.data(), raw + 9, nonce.size());
        const std::uint32_t plaintextLen = readBE32(raw + 21);

        std::array<std::uint8_t, 32> mk{};
        {
            std::lock_guard lock(readMutex);
            if (epoch != readRatchet.epoch()) {
                return Error{ErrorCode::InvalidData, "sealed key epoch mismatch"};
            }
            auto mkRes = readRatchet.readKeyForStep(ratchetStep);
            if (!mkRes) {
                return mkRes.error();
            }
            mk = mkRes.value();
        }

        std::vector<std::uint8_t> aad;
        aad.reserve(sealedKey.size() + kHeaderSize);
        aad.insert(aad.end(), sealedKey.begin(), sealedKey.end());
        aad.insert(aad.end(), raw, raw + kHeaderSize);

        auto ptRes =
            chachaUnseal(mk, nonce, aad, {raw + kHeaderSize, sealedData.size() - kHeaderSize});
        OPENSSL_cleanse(mk.data(), mk.size());
        if (!ptRes) {
            return ptRes.error();
        }

        if (plaintextLen > ptRes.value().size()) {
            OPENSSL_cleanse(ptRes.value().data(), ptRes.value().size());
            return Error{ErrorCode::InvalidData, "plaintext_len exceeds decrypted padded buffer"};
        }

        std::vector<std::byte> out(plaintextLen);
        if (plaintextLen > 0) {
            std::memcpy(out.data(), ptRes.value().data(), plaintextLen);
        }
        OPENSSL_cleanse(ptRes.value().data(), ptRes.value().size());
        return out;
    }
};

SealedBackend::SealedBackend(std::shared_ptr<IStorageBackend> inner,
                             const SealedBackendConfig& config)
    : impl_(std::make_unique<Impl>(std::move(inner), config)) {}

SealedBackend::~SealedBackend() = default;

std::size_t SealedBackend::padmeLength(std::size_t len, std::size_t floorBytes) noexcept {
    const std::size_t effective = std::max(len, floorBytes);
    if (effective == 0) {
        return 0;
    }
    const unsigned int e = static_cast<unsigned int>(std::bit_width(effective) - 1);
    if (e == 0) {
        return effective;
    }
    const unsigned int s = static_cast<unsigned int>(std::bit_width(e));
    if (e <= s) {
        return effective;
    }
    const unsigned int lastBits = e - s;
    const std::size_t bitMask = (std::size_t{1} << lastBits) - 1;
    return (effective + bitMask) & ~bitMask;
}

Result<std::string> SealedBackend::sealKey(std::string_view key, bool preserveTrailingSlash) const {
    if (key.empty()) {
        return impl_->mailboxPrefix;
    }
    const bool trailingSlash = preserveTrailingSlash && key.back() == '/';
    const std::string_view trimmed = trailingSlash ? key.substr(0, key.size() - 1) : key;
    if (trimmed.empty()) {
        return Error{ErrorCode::InvalidArgument, "empty key segment"};
    }

    std::string out = impl_->mailboxPrefix;
    std::size_t start = 0;
    std::uint32_t depth = 0;
    while (start <= trimmed.size()) {
        const std::size_t slash = trimmed.find('/', start);
        const std::string_view seg = (slash == std::string_view::npos)
                                         ? trimmed.substr(start)
                                         : trimmed.substr(start, slash - start);
        if (seg.empty()) {
            return Error{ErrorCode::InvalidArgument, "empty key segment"};
        }
        if (depth > 0) {
            out.push_back('/');
        }
        std::array<std::uint8_t, 4> depthBe{};
        writeBE32(depthBe.data(), depth);

        if (seg.size() > kMaxInlineSegmentBytes) {
            std::vector<std::uint8_t> macInput;
            macInput.reserve(depthBe.size() + seg.size());
            macInput.insert(macInput.end(), depthBe.begin(), depthBe.end());
            macInput.insert(macInput.end(), seg.begin(), seg.end());

            auto mac = hmacSha256(impl_->siv.rawKey(), macInput);
            if (!mac) {
                return mac.error();
            }
            std::string compacted = "~" + base64UrlEncode(mac.value());
            {
                std::lock_guard lock(impl_->compactedMutex);
                impl_->compactedSegments.emplace(compactedMapKey(depth, compacted),
                                                 std::string(seg));
            }
            out += compacted;
        } else {
            auto sealedSeg = impl_->siv.seal(
                {reinterpret_cast<const std::uint8_t*>(seg.data()), seg.size()}, depthBe);
            if (!sealedSeg) {
                return sealedSeg.error();
            }
            out += base64UrlEncode(sealedSeg.value());
        }

        if (out.size() > kMaxSealedKeyBytes) {
            return Error{ErrorCode::InvalidArgument,
                         "sealed key exceeds 1024-byte object-store limit"};
        }

        ++depth;
        if (slash == std::string_view::npos) {
            break;
        }
        start = slash + 1;
    }

    if (trailingSlash) {
        if (out.size() + 1 > kMaxSealedKeyBytes) {
            return Error{ErrorCode::InvalidArgument,
                         "sealed key exceeds 1024-byte object-store limit"};
        }
        out.push_back('/');
    }
    return out;
}

Result<std::string> SealedBackend::unsealKey(std::string_view sealedKey) const {
    if (!sealedKey.starts_with(impl_->mailboxPrefix)) {
        return Error{ErrorCode::InvalidData, "sealed key does not match mailbox prefix"};
    }
    const std::string_view rest = sealedKey.substr(impl_->mailboxPrefix.size());
    if (rest.empty()) {
        return Error{ErrorCode::InvalidData, "empty sealed key after mailbox prefix"};
    }

    std::string out;
    std::size_t start = 0;
    std::uint32_t depth = 0;
    while (start <= rest.size()) {
        const std::size_t slash = rest.find('/', start);
        const std::string_view seg = (slash == std::string_view::npos)
                                         ? rest.substr(start)
                                         : rest.substr(start, slash - start);
        if (seg.empty()) {
            return Error{ErrorCode::InvalidData, "empty sealed key segment"};
        }
        if (depth > 0) {
            out.push_back('/');
        }
        if (seg.starts_with("~")) {
            const std::string mapKey = compactedMapKey(depth, seg);
            std::optional<std::string> resolved;
            {
                std::lock_guard lock(impl_->compactedMutex);
                auto it = impl_->compactedSegments.find(mapKey);
                if (it != impl_->compactedSegments.end()) {
                    resolved = it->second;
                }
            }
            if (!resolved && impl_->inner) {
                const std::string segmapObjKey =
                    ".yams-sealed-segmap/" + impl_->mailboxPrefix + mapKey;
                auto fetched = impl_->inner->retrieve(segmapObjKey);
                if (fetched) {
                    std::array<std::uint8_t, 4> depthBe{};
                    writeBE32(depthBe.data(), depth);
                    std::span<const std::uint8_t> ct{
                        reinterpret_cast<const std::uint8_t*>(fetched.value().data()),
                        fetched.value().size()};
                    auto pt = impl_->siv.unseal(ct, depthBe);
                    if (!pt) {
                        return pt.error();
                    }
                    std::vector<std::uint8_t> macInput;
                    macInput.reserve(depthBe.size() + pt.value().size());
                    macInput.insert(macInput.end(), depthBe.begin(), depthBe.end());
                    macInput.insert(macInput.end(), pt.value().begin(), pt.value().end());
                    auto mac = hmacSha256(impl_->siv.rawKey(), macInput);
                    if (!mac || ("~" + base64UrlEncode(mac.value())) != seg) {
                        return Error{ErrorCode::InvalidData,
                                     "compacted segment mapping digest mismatch"};
                    }
                    std::string segStr(reinterpret_cast<const char*>(pt.value().data()),
                                       pt.value().size());
                    {
                        std::lock_guard lock(impl_->compactedMutex);
                        impl_->compactedSegments.emplace(mapKey, segStr);
                    }
                    resolved = std::move(segStr);
                }
            }
            if (!resolved) {
                return Error{ErrorCode::InvalidData,
                             "cannot unseal unknown or cross-depth compacted segment"};
            }
            out += *resolved;
        } else {
            auto decoded = base64UrlDecode(seg);
            if (!decoded) {
                return decoded.error();
            }
            std::array<std::uint8_t, 4> depthBe{};
            writeBE32(depthBe.data(), depth);
            auto pt = impl_->siv.unseal(decoded.value(), depthBe);
            if (!pt) {
                return pt.error();
            }
            out.append(reinterpret_cast<const char*>(pt.value().data()), pt.value().size());
        }
        ++depth;
        if (slash == std::string_view::npos) {
            break;
        }
        start = slash + 1;
    }
    return out;
}

Result<void> SealedBackend::initialize(const BackendConfig& config) {
    if (!impl_->inner) {
        return Error{ErrorCode::InvalidState, "inner storage backend is null"};
    }
    return impl_->inner->initialize(config);
}

Result<void> SealedBackend::store(std::string_view key, std::span<const std::byte> data) {
    if (!impl_->inner) {
        return Error{ErrorCode::InvalidState, "inner storage backend is null"};
    }
    auto sk = sealKey(key, false);
    if (!sk) {
        return sk.error();
    }
    // Persist encrypted mappings for any compacted (>256-byte) segments so a fresh
    // SealedBackend instance after restart can unseal them during list()/listPage().
    {
        std::size_t start = 0;
        std::uint32_t depth = 0;
        while (start <= key.size()) {
            const std::size_t slash = key.find('/', start);
            const std::string_view seg = (slash == std::string_view::npos)
                                             ? key.substr(start)
                                             : key.substr(start, slash - start);
            if (seg.size() > kMaxInlineSegmentBytes) {
                std::array<std::uint8_t, 4> depthBe{};
                writeBE32(depthBe.data(), depth);
                std::vector<std::uint8_t> macInput;
                macInput.reserve(depthBe.size() + seg.size());
                macInput.insert(macInput.end(), depthBe.begin(), depthBe.end());
                macInput.insert(macInput.end(), seg.begin(), seg.end());
                auto mac = hmacSha256(impl_->siv.rawKey(), macInput);
                if (!mac) {
                    return mac.error();
                }
                const std::string compacted = "~" + base64UrlEncode(mac.value());
                const std::string mapKey = compactedMapKey(depth, compacted);
                const std::string segmapObjKey =
                    ".yams-sealed-segmap/" + impl_->mailboxPrefix + mapKey;
                auto exists = impl_->inner->exists(segmapObjKey);
                if (!exists) {
                    return exists.error();
                }
                if (!exists.value()) {
                    auto sealedSeg = impl_->siv.seal(
                        {reinterpret_cast<const std::uint8_t*>(seg.data()), seg.size()}, depthBe);
                    if (!sealedSeg) {
                        return sealedSeg.error();
                    }
                    std::vector<std::byte> bytes(sealedSeg.value().size());
                    std::memcpy(bytes.data(), sealedSeg.value().data(), sealedSeg.value().size());
                    if (auto stored = impl_->inner->store(segmapObjKey, bytes); !stored) {
                        return stored.error();
                    }
                }
            }
            ++depth;
            if (slash == std::string_view::npos) {
                break;
            }
            start = slash + 1;
        }
    }
    auto sealed = impl_->sealValue(key, sk.value(), data);
    if (!sealed) {
        return sealed.error();
    }
    return impl_->inner->store(sk.value(), sealed.value());
}

Result<std::vector<std::byte>> SealedBackend::retrieve(std::string_view key) const {
    if (!impl_->inner) {
        return Error{ErrorCode::InvalidState, "inner storage backend is null"};
    }
    auto sk = sealKey(key, false);
    if (!sk) {
        return sk.error();
    }
    auto raw = impl_->inner->retrieve(sk.value());
    if (!raw) {
        return raw.error();
    }
    return impl_->unsealValue(sk.value(), raw.value());
}

Result<bool> SealedBackend::exists(std::string_view key) const {
    if (!impl_->inner) {
        return Error{ErrorCode::InvalidState, "inner storage backend is null"};
    }
    auto sk = sealKey(key, false);
    if (!sk) {
        return sk.error();
    }
    return impl_->inner->exists(sk.value());
}

Result<void> SealedBackend::remove(std::string_view key) {
    if (!impl_->inner) {
        return Error{ErrorCode::InvalidState, "inner storage backend is null"};
    }
    auto sk = sealKey(key, false);
    if (!sk) {
        return sk.error();
    }
    return impl_->inner->remove(sk.value());
}

Result<std::vector<std::string>> SealedBackend::list(std::string_view prefix) const {
    if (!impl_->inner) {
        return Error{ErrorCode::InvalidState, "inner storage backend is null"};
    }
    auto sp = sealKey(prefix, true);
    if (!sp) {
        return sp.error();
    }
    auto rawKeys = impl_->inner->list(sp.value());
    if (!rawKeys) {
        return rawKeys.error();
    }
    std::vector<std::string> out;
    out.reserve(rawKeys.value().size());
    for (const auto& rk : rawKeys.value()) {
        auto uk = unsealKey(rk);
        if (!uk) {
            return uk.error();
        }
        out.push_back(std::move(uk.value()));
    }
    return out;
}

Result<ObjectListPage> SealedBackend::listPage(std::string_view prefix,
                                               std::optional<std::string_view> cursor,
                                               std::size_t limit) const {
    if (!impl_->inner) {
        return Error{ErrorCode::InvalidState, "inner storage backend is null"};
    }
    auto sp = sealKey(prefix, true);
    if (!sp) {
        return sp.error();
    }
    auto pageRes = impl_->inner->listPage(sp.value(), cursor, limit);
    if (!pageRes) {
        return pageRes.error();
    }
    ObjectListPage out;
    out.keys.reserve(pageRes.value().keys.size());
    for (const auto& rk : pageRes.value().keys) {
        auto uk = unsealKey(rk);
        if (!uk) {
            return uk.error();
        }
        out.keys.push_back(std::move(uk.value()));
    }
    out.nextCursor = std::move(pageRes.value().nextCursor);
    return out;
}

Result<::yams::StorageStats> SealedBackend::getStats() const {
    if (!impl_->inner) {
        return Error{ErrorCode::InvalidState, "inner storage backend is null"};
    }
    return impl_->inner->getStats();
}

std::future<Result<void>> SealedBackend::storeAsync(std::string_view key,
                                                    std::span<const std::byte> data) {
    std::string keyCopy(key);
    std::vector<std::byte> dataCopy(data.begin(), data.end());
    return std::async(
        std::launch::async,
        [this, k = std::move(keyCopy), d = std::move(dataCopy)]() mutable { return store(k, d); });
}

std::future<Result<std::vector<std::byte>>>
SealedBackend::retrieveAsync(std::string_view key) const {
    std::string keyCopy(key);
    return std::async(std::launch::async, [this, k = std::move(keyCopy)]() { return retrieve(k); });
}

std::string SealedBackend::getType() const {
    if (!impl_->inner) {
        return "sealed";
    }
    return "sealed(" + impl_->inner->getType() + ")";
}

bool SealedBackend::isRemote() const {
    return impl_->inner ? impl_->inner->isRemote() : false;
}

Result<void> SealedBackend::flush() {
    if (!impl_->inner) {
        return Error{ErrorCode::InvalidState, "inner storage backend is null"};
    }
    return impl_->inner->flush();
}

Result<void> SealedBackend::clear() {
    if (!impl_->inner) {
        return Error{ErrorCode::InvalidState, "inner storage backend is null"};
    }
    auto rawKeys = impl_->inner->list(impl_->mailboxPrefix);
    if (!rawKeys) {
        return rawKeys.error();
    }
    for (const auto& rk : rawKeys.value()) {
        if (auto removed = impl_->inner->remove(rk); !removed) {
            return removed.error();
        }
    }
    return {};
}

void SealedBackend::requestCancel() noexcept {
    if (impl_->inner) {
        impl_->inner->requestCancel();
    }
}

void SealedBackend::resetCancel() noexcept {
    if (impl_->inner) {
        impl_->inner->resetCancel();
    }
}

void SealedBackend::retireReadRatchetBelow(std::uint32_t minStep) {
    std::lock_guard lock(impl_->readMutex);
    impl_->readRatchet.retireBelow(minStep);
}

std::uint32_t SealedBackend::writeRatchetStep() const noexcept {
    std::lock_guard lock(impl_->writeMutex);
    return impl_->writeRatchet.currentStep();
}

std::uint32_t SealedBackend::readRatchetStep() const noexcept {
    std::lock_guard lock(impl_->readMutex);
    return impl_->readRatchet.currentStep();
}

std::string SealedBackend::mailboxPrefix() const {
    return impl_->mailboxPrefix;
}

} // namespace yams::storage
