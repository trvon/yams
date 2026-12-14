// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#include <yams/storage/sealed_backend.h>

#include <yams/crypto/encoding.h>
#include <yams/crypto/kdf.h>
#include <yams/crypto/openssl_raii.h>

#include <openssl/crypto.h>
#include <openssl/evp.h>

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

constexpr std::size_t kMaxAeadPayloadBytes =
    static_cast<std::size_t>(std::numeric_limits<int>::max() - 16);
constexpr std::size_t kMaxAeadAadBytes = static_cast<std::size_t>(std::numeric_limits<int>::max());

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

Result<std::array<std::uint8_t, 32>> deriveHkdf32(const std::array<std::uint8_t, 32>& ikm,
                                                  std::span<const std::uint8_t> info) {
    auto derived = yams::crypto::hkdfSha256(ikm, {}, info, 32);
    if (!derived) {
        return derived.error();
    }
    std::array<std::uint8_t, 32> out{};
    std::memcpy(out.data(), derived.value().data(), out.size());
    OPENSSL_cleanse(derived.value().data(), derived.value().size());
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
        if (pt.size() > kMaxAeadPayloadBytes || aad.size() > kMaxAeadAadBytes) {
            return Error{ErrorCode::InvalidArgument, "AES-256-SIV input exceeds OpenSSL limit"};
        }
        yams::crypto::CipherCtxPtr ctx(EVP_CIPHER_CTX_new());
        if (!ctx) {
            return Error{ErrorCode::InternalError, "EVP_CIPHER_CTX_new failed"};
        }

        if (EVP_EncryptInit_ex2(ctx.get(), cipher_, key_.data(), nullptr, nullptr) != 1) {
            return Error{ErrorCode::InternalError,
                         "AES-256-SIV EncryptInit failed: " + yams::crypto::opensslErrorString()};
        }
        int outLen = 0;
        if (!aad.empty()) {
            if (EVP_EncryptUpdate(ctx.get(), nullptr, &outLen, aad.data(),
                                  static_cast<int>(aad.size())) != 1) {
                return Error{ErrorCode::InternalError,
                             "AES-256-SIV AAD failed: " + yams::crypto::opensslErrorString()};
            }
        }
        std::vector<std::uint8_t> out(16 + pt.size());
        int ctLen = 0;
        if (EVP_EncryptUpdate(ctx.get(), out.data() + 16, &ctLen, pt.data(),
                              static_cast<int>(pt.size())) != 1) {
            return Error{ErrorCode::InternalError,
                         "AES-256-SIV EncryptUpdate failed: " + yams::crypto::opensslErrorString()};
        }
        int finLen = 0;
        if (EVP_EncryptFinal_ex(ctx.get(), out.data() + 16 + ctLen, &finLen) != 1) {
            return Error{ErrorCode::InternalError,
                         "AES-256-SIV EncryptFinal failed: " + yams::crypto::opensslErrorString()};
        }
        if (EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_AEAD_GET_TAG, 16, out.data()) != 1) {
            return Error{ErrorCode::InternalError,
                         "AES-256-SIV GET_TAG failed: " + yams::crypto::opensslErrorString()};
        }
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
        const std::size_t ctSize = sealed.size() - 16;
        if (ctSize > kMaxAeadPayloadBytes || aad.size() > kMaxAeadAadBytes) {
            return Error{ErrorCode::InvalidArgument, "AES-256-SIV input exceeds OpenSSL limit"};
        }
        yams::crypto::CipherCtxPtr ctx(EVP_CIPHER_CTX_new());
        if (!ctx) {
            return Error{ErrorCode::InternalError, "EVP_CIPHER_CTX_new failed"};
        }

        if (EVP_DecryptInit_ex2(ctx.get(), cipher_, key_.data(), nullptr, nullptr) != 1) {
            return Error{ErrorCode::InternalError,
                         "AES-256-SIV DecryptInit failed: " + yams::crypto::opensslErrorString()};
        }
        if (EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_AEAD_SET_TAG, 16,
                                const_cast<std::uint8_t*>(sealed.data())) != 1) {
            return Error{ErrorCode::InternalError,
                         "AES-256-SIV SET_TAG failed: " + yams::crypto::opensslErrorString()};
        }
        int outLen = 0;
        if (!aad.empty()) {
            if (EVP_DecryptUpdate(ctx.get(), nullptr, &outLen, aad.data(),
                                  static_cast<int>(aad.size())) != 1) {
                return Error{ErrorCode::InvalidData, "AES-256-SIV Decrypt AAD failed"};
            }
        }
        std::vector<std::uint8_t> pt(ctSize);
        int ptLen = 0;
        if (EVP_DecryptUpdate(ctx.get(), pt.data(), &ptLen, sealed.data() + 16,
                              static_cast<int>(ctSize)) != 1) {
            OPENSSL_cleanse(pt.data(), pt.size());
            return Error{ErrorCode::InvalidData, "AES-256-SIV authentication failed"};
        }
        int finLen = 0;
        if (EVP_DecryptFinal_ex(ctx.get(), pt.data() + ptLen, &finLen) != 1) {
            OPENSSL_cleanse(pt.data(), pt.size());
            return Error{ErrorCode::InvalidData, "AES-256-SIV authentication failed"};
        }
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
    if (pt.size() > kMaxAeadPayloadBytes || aad.size() > kMaxAeadAadBytes) {
        return Error{ErrorCode::InvalidArgument, "ChaCha20-Poly1305 input exceeds OpenSSL limit"};
    }
    yams::crypto::CipherCtxPtr ctx(EVP_CIPHER_CTX_new());
    if (!ctx) {
        return Error{ErrorCode::InternalError, "EVP_CIPHER_CTX_new failed"};
    }

    if (EVP_EncryptInit_ex(ctx.get(), EVP_chacha20_poly1305(), nullptr, nullptr, nullptr) != 1 ||
        EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_AEAD_SET_IVLEN, 12, nullptr) != 1 ||
        EVP_EncryptInit_ex(ctx.get(), nullptr, nullptr, key.data(), nonce.data()) != 1) {
        return Error{ErrorCode::InternalError,
                     "ChaCha20-Poly1305 init failed: " + yams::crypto::opensslErrorString()};
    }
    int outLen = 0;
    if (!aad.empty()) {
        if (EVP_EncryptUpdate(ctx.get(), nullptr, &outLen, aad.data(),
                              static_cast<int>(aad.size())) != 1) {
            return Error{ErrorCode::InternalError, "ChaCha20-Poly1305 AAD failed"};
        }
    }
    std::vector<std::uint8_t> out(pt.size() + 16);
    int ctLen = 0;
    if (!pt.empty()) {
        if (EVP_EncryptUpdate(ctx.get(), out.data(), &ctLen, pt.data(),
                              static_cast<int>(pt.size())) != 1) {
            return Error{ErrorCode::InternalError, "ChaCha20-Poly1305 EncryptUpdate failed"};
        }
    }
    int finLen = 0;
    if (EVP_EncryptFinal_ex(ctx.get(), out.data() + ctLen, &finLen) != 1) {
        return Error{ErrorCode::InternalError, "ChaCha20-Poly1305 EncryptFinal failed"};
    }
    if (EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_AEAD_GET_TAG, 16, out.data() + ctLen + finLen) !=
        1) {
        return Error{ErrorCode::InternalError, "ChaCha20-Poly1305 GET_TAG failed"};
    }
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
    if (ctSize > kMaxAeadPayloadBytes || aad.size() > kMaxAeadAadBytes) {
        return Error{ErrorCode::InvalidArgument, "ChaCha20-Poly1305 input exceeds OpenSSL limit"};
    }

    yams::crypto::CipherCtxPtr ctx(EVP_CIPHER_CTX_new());
    if (!ctx) {
        return Error{ErrorCode::InternalError, "EVP_CIPHER_CTX_new failed"};
    }

    if (EVP_DecryptInit_ex(ctx.get(), EVP_chacha20_poly1305(), nullptr, nullptr, nullptr) != 1 ||
        EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_AEAD_SET_IVLEN, 12, nullptr) != 1 ||
        EVP_DecryptInit_ex(ctx.get(), nullptr, nullptr, key.data(), nonce.data()) != 1) {
        return Error{ErrorCode::InternalError, "ChaCha20-Poly1305 decrypt init failed"};
    }
    int outLen = 0;
    if (!aad.empty()) {
        if (EVP_DecryptUpdate(ctx.get(), nullptr, &outLen, aad.data(),
                              static_cast<int>(aad.size())) != 1) {
            return Error{ErrorCode::InvalidData, "ChaCha20-Poly1305 decrypt AAD failed"};
        }
    }
    std::vector<std::uint8_t> pt(ctSize);
    int ptLen = 0;
    if (ctSize > 0) {
        if (EVP_DecryptUpdate(ctx.get(), pt.data(), &ptLen, ctWithTag.data(),
                              static_cast<int>(ctSize)) != 1) {
            OPENSSL_cleanse(pt.data(), pt.size());
            return Error{ErrorCode::InvalidData, "ChaCha20-Poly1305 DecryptUpdate failed"};
        }
    }
    if (EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_AEAD_SET_TAG, 16,
                            const_cast<std::uint8_t*>(ctWithTag.data() + ctSize)) != 1) {
        OPENSSL_cleanse(pt.data(), pt.size());
        return Error{ErrorCode::InvalidData, "ChaCha20-Poly1305 SET_TAG failed"};
    }
    int finLen = 0;
    if (EVP_DecryptFinal_ex(ctx.get(), pt.data() + ptLen, &finLen) != 1) {
        OPENSSL_cleanse(pt.data(), pt.size());
        return Error{ErrorCode::InvalidData, "ChaCha20-Poly1305 authentication failed"};
    }
    pt.resize(static_cast<std::size_t>(ptLen + finLen));
    return pt;
}

class ForwardSecureRatchet {
public:
    static constexpr std::uint32_t kMaxSkip = 4096;
    static constexpr std::size_t kMaxSkippedKeys = 4096;

    struct CandidateReadKey {
        std::array<std::uint8_t, 32> key{};
        bool alreadyCached{false};
    };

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

    /// Derive the candidate message key for `targetStep` without mutating ratchet state.
    /// Callers MUST verify the AEAD tag before invoking `commitReadStep(targetStep)`.
    Result<CandidateReadKey> deriveCandidateReadKey(std::uint32_t targetStep) const {
        if (targetStep == std::numeric_limits<std::uint32_t>::max()) {
            return Error{ErrorCode::InvalidData, "ratchet step space exhausted"};
        }
        if (auto it = skippedKeys_.find(targetStep); it != skippedKeys_.end()) {
            return CandidateReadKey{it->second, true};
        }
        if (targetStep < step_) {
            return Error{ErrorCode::InvalidData, "ratchet step already retired (forward-secure)"};
        }
        if (targetStep - step_ > kMaxSkip) {
            return Error{ErrorCode::InvalidData, "ratchet jump exceeds max skip window"};
        }
        const std::size_t newEntries = static_cast<std::size_t>(targetStep - step_) + 1;
        if (skippedKeys_.size() + newEntries > kMaxSkippedKeys) {
            return Error{ErrorCode::ResourceExhausted, "ratchet skipped-key cache limit reached"};
        }

        std::array<std::uint8_t, 32> tmpCk = chainKey_;
        yams::crypto::ScopedCleanse ckGuard(tmpCk);

        std::array<std::uint8_t, 32> candidateMk{};
        for (std::uint32_t s = step_; s <= targetStep; ++s) {
            auto stepRes = deriveStep(epoch_, s, tmpCk);
            if (!stepRes) {
                OPENSSL_cleanse(candidateMk.data(), candidateMk.size());
                return stepRes.error();
            }
            OPENSSL_cleanse(tmpCk.data(), tmpCk.size());
            tmpCk = stepRes.value().second;
            OPENSSL_cleanse(stepRes.value().second.data(), stepRes.value().second.size());
            if (s == targetStep) {
                candidateMk = stepRes.value().first;
            }
            OPENSSL_cleanse(stepRes.value().first.data(), stepRes.value().first.size());
        }
        return CandidateReadKey{candidateMk, false};
    }

    /// Commit the ratchet advance and populate `skippedKeys_` up to `targetStep` AFTER AEAD
    /// authentication has succeeded.
    Result<void> commitReadStep(std::uint32_t targetStep) {
        if (targetStep == std::numeric_limits<std::uint32_t>::max()) {
            return Error{ErrorCode::InvalidData, "ratchet step space exhausted"};
        }
        if (skippedKeys_.contains(targetStep) || targetStep < step_) {
            return {};
        }
        if (targetStep - step_ > kMaxSkip) {
            return Error{ErrorCode::InvalidData, "ratchet jump exceeds max skip window"};
        }
        const std::size_t newEntries = static_cast<std::size_t>(targetStep - step_) + 1;
        if (skippedKeys_.size() + newEntries > kMaxSkippedKeys) {
            return Error{ErrorCode::ResourceExhausted, "ratchet skipped-key cache limit reached"};
        }
        while (step_ <= targetStep) {
            const std::uint32_t s = step_;
            auto mk = deriveAndAdvance(s);
            if (!mk) {
                return mk.error();
            }
            skippedKeys_[s] = mk.value();
            OPENSSL_cleanse(mk.value().data(), mk.value().size());
        }
        return {};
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
    static Result<std::pair<std::array<std::uint8_t, 32>, std::array<std::uint8_t, 32>>>
    deriveStep(std::uint32_t epoch, std::uint32_t s, const std::array<std::uint8_t, 32>& ck) {
        std::array<std::uint8_t, 25> mkInfo{};
        std::memcpy(mkInfo.data(), "yams-sealed-mk-v1", 17);
        writeBE32(mkInfo.data() + 17, epoch);
        writeBE32(mkInfo.data() + 21, s);

        std::array<std::uint8_t, 25> ckInfo{};
        std::memcpy(ckInfo.data(), "yams-sealed-ck-v1", 17);
        writeBE32(ckInfo.data() + 17, epoch);
        writeBE32(ckInfo.data() + 21, s);

        auto mk = deriveHkdf32(ck, mkInfo);
        if (!mk) {
            return mk.error();
        }
        auto nextCk = deriveHkdf32(ck, ckInfo);
        if (!nextCk) {
            OPENSSL_cleanse(mk.value().data(), mk.value().size());
            return nextCk.error();
        }
        return std::make_pair(mk.value(), nextCk.value());
    }

    Result<std::array<std::uint8_t, 32>> deriveAndAdvance(std::uint32_t s) {
        auto stepRes = deriveStep(epoch_, s, chainKey_);
        if (!stepRes) {
            return stepRes.error();
        }
        OPENSSL_cleanse(chainKey_.data(), chainKey_.size());
        chainKey_ = stepRes.value().second;
        OPENSSL_cleanse(stepRes.value().second.data(), stepRes.value().second.size());
        ++step_;
        return stepRes.value().first;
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
          mailboxPrefix(yams::crypto::base64UrlEncode(config.mailboxId) + "/"),
          writeRatchet(config.keyEpoch, config.initialChainKey),
          readRatchet(config.keyEpoch, config.initialChainKey) {}

    Result<std::vector<std::byte>> sealValue(std::string_view plaintextKey,
                                             std::string_view sealedKey,
                                             std::span<const std::byte> data) {
        if (data.size() > kMaxAeadPayloadBytes) {
            return Error{ErrorCode::InvalidArgument, "payload exceeds sealed AEAD size limit"};
        }
        const std::size_t floorBytes = isIndexKey(plaintextKey) ? kIndexFloorBytes : 0;
        const std::size_t paddedLen = SealedBackend::padmeLength(data.size(), floorBytes);
        if (paddedLen > kMaxAeadPayloadBytes) {
            return Error{ErrorCode::InvalidArgument,
                         "padded payload exceeds sealed AEAD size limit"};
        }

        std::uint32_t epoch = 0;
        std::uint32_t ratchetStep = 0;
        std::array<std::uint8_t, 32> mk{};
        yams::crypto::ScopedCleanse mkGuard(mk);
        {
            std::lock_guard lock(writeMutex);
            auto stepAndKey = writeRatchet.nextWriteKey();
            if (!stepAndKey) {
                return stepAndKey.error();
            }
            epoch = writeRatchet.epoch();
            ratchetStep = stepAndKey.value().first;
            mk = stepAndKey.value().second;
            OPENSSL_cleanse(stepAndKey.value().second.data(), stepAndKey.value().second.size());
        }

        std::array<std::uint8_t, 12> nonce{};
        if (auto rng = yams::crypto::randomBytes(nonce); !rng) {
            return rng.error();
        }

        std::array<std::uint8_t, kHeaderSize> header{};
        header[0] = kFormatVersion;
        writeBE32(header.data() + 1, epoch);
        writeBE32(header.data() + 5, ratchetStep);
        std::memcpy(header.data() + 9, nonce.data(), nonce.size());
        writeBE32(header.data() + 21, static_cast<std::uint32_t>(data.size()));

        std::vector<std::uint8_t> padded(paddedLen, 0);
        yams::crypto::ScopedCleanse paddedGuard(padded);
        if (!data.empty()) {
            std::memcpy(padded.data(), data.data(), data.size());
        }

        std::vector<std::uint8_t> aad;
        aad.reserve(sealedKey.size() + kHeaderSize);
        aad.insert(aad.end(), sealedKey.begin(), sealedKey.end());
        aad.insert(aad.end(), header.begin(), header.end());

        auto ct = chachaSeal(mk, nonce, aad, padded);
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
        yams::crypto::ScopedCleanse mkGuard(mk);
        bool alreadyCached = false;
        {
            std::lock_guard lock(readMutex);
            if (epoch != readRatchet.epoch()) {
                return Error{ErrorCode::InvalidData, "sealed key epoch mismatch"};
            }
            auto candidate = readRatchet.deriveCandidateReadKey(ratchetStep);
            if (!candidate) {
                return candidate.error();
            }
            mk = candidate.value().key;
            OPENSSL_cleanse(candidate.value().key.data(), candidate.value().key.size());
            alreadyCached = candidate.value().alreadyCached;
        }

        std::vector<std::uint8_t> aad;
        aad.reserve(sealedKey.size() + kHeaderSize);
        aad.insert(aad.end(), sealedKey.begin(), sealedKey.end());
        aad.insert(aad.end(), raw, raw + kHeaderSize);

        auto ptRes =
            chachaUnseal(mk, nonce, aad, {raw + kHeaderSize, sealedData.size() - kHeaderSize});
        if (!ptRes) {
            return ptRes.error();
        }
        yams::crypto::ScopedCleanse ptGuard(ptRes.value());

        if (plaintextLen > ptRes.value().size()) {
            return Error{ErrorCode::InvalidData, "plaintext_len exceeds decrypted padded buffer"};
        }

        if (!alreadyCached) {
            std::lock_guard lock(readMutex);
            if (auto committed = readRatchet.commitReadStep(ratchetStep); !committed) {
                return committed.error();
            }
        }

        std::vector<std::byte> out(plaintextLen);
        if (plaintextLen > 0) {
            std::memcpy(out.data(), ptRes.value().data(), plaintextLen);
        }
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

            auto mac = yams::crypto::hmacSha256(impl_->siv.rawKey(), macInput);
            if (!mac) {
                return mac.error();
            }
            std::string compacted = "~" + yams::crypto::base64UrlEncode(mac.value());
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
            out += yams::crypto::base64UrlEncode(sealedSeg.value());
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
                    auto mac = yams::crypto::hmacSha256(impl_->siv.rawKey(), macInput);
                    if (!mac) {
                        return Error{ErrorCode::InvalidData,
                                     "compacted segment mapping digest mismatch"};
                    }
                    const std::string expectedToken =
                        "~" + yams::crypto::base64UrlEncode(mac.value());
                    if (!yams::crypto::constantTimeEqual(expectedToken, seg)) {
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
            auto decoded = yams::crypto::base64UrlDecode(seg);
            if (!decoded) {
                return Error{ErrorCode::InvalidData, "invalid base64url sealed key segment"};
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
                auto mac = yams::crypto::hmacSha256(impl_->siv.rawKey(), macInput);
                if (!mac) {
                    return mac.error();
                }
                const std::string compacted = "~" + yams::crypto::base64UrlEncode(mac.value());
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
