// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/crypto/pq_noise.h>

#include <openssl/core_names.h>
#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/kdf.h>
#include <openssl/opensslv.h>
#include <openssl/params.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <string>
#include <string_view>
#include <utility>

namespace yams::crypto {
namespace {

constexpr std::string_view kProtocolName = "Noise_PQKK_X25519+MLKEM768_ChaChaPoly_SHA256";
constexpr std::string_view kMixInfo = "pqkk-mix";
constexpr std::string_view kSplitInfo = "pqkk-split";
constexpr std::array<std::uint8_t, kAeadNonceSize> kZeroNonce{};

[[maybe_unused]] constexpr const char* kNotSupportedMsg = "OpenSSL >= 3.5 required for ML-KEM-768";

struct PkeyDeleter {
    void operator()(EVP_PKEY* p) const noexcept { EVP_PKEY_free(p); }
};
using PkeyPtr = std::unique_ptr<EVP_PKEY, PkeyDeleter>;

struct PkeyCtxDeleter {
    void operator()(EVP_PKEY_CTX* p) const noexcept { EVP_PKEY_CTX_free(p); }
};
using PkeyCtxPtr = std::unique_ptr<EVP_PKEY_CTX, PkeyCtxDeleter>;

struct CipherCtxDeleter {
    void operator()(EVP_CIPHER_CTX* p) const noexcept { EVP_CIPHER_CTX_free(p); }
};
using CipherCtxPtr = std::unique_ptr<EVP_CIPHER_CTX, CipherCtxDeleter>;

struct CipherDeleter {
    void operator()(EVP_CIPHER* p) const noexcept { EVP_CIPHER_free(p); }
};
using CipherPtr = std::unique_ptr<EVP_CIPHER, CipherDeleter>;

struct MdCtxDeleter {
    void operator()(EVP_MD_CTX* p) const noexcept { EVP_MD_CTX_free(p); }
};
using MdCtxPtr = std::unique_ptr<EVP_MD_CTX, MdCtxDeleter>;

struct KdfDeleter {
    void operator()(EVP_KDF* p) const noexcept { EVP_KDF_free(p); }
};
using KdfPtr = std::unique_ptr<EVP_KDF, KdfDeleter>;

struct KdfCtxDeleter {
    void operator()(EVP_KDF_CTX* p) const noexcept { EVP_KDF_CTX_free(p); }
};
using KdfCtxPtr = std::unique_ptr<EVP_KDF_CTX, KdfCtxDeleter>;

/// RAII helper that cleanses a byte buffer on scope exit.
class ScopedCleanse {
public:
    ScopedCleanse(void* data, std::size_t size) noexcept : data_(data), size_(size) {}
    ~ScopedCleanse() {
        if (data_ != nullptr && size_ > 0) {
            OPENSSL_cleanse(data_, size_);
        }
    }
    ScopedCleanse(const ScopedCleanse&) = delete;
    ScopedCleanse& operator=(const ScopedCleanse&) = delete;

private:
    void* data_;
    std::size_t size_;
};

std::string opensslErrorString(const char* context) {
    unsigned long err = ERR_get_error();
    ERR_clear_error();
    if (err == 0) {
        return std::string(context);
    }
    char buf[256]{};
    ERR_error_string_n(err, buf, sizeof(buf));
    return std::string(context) + ": " + buf;
}

/// Encodes a 64-bit monotonic counter into a 12-byte Noise nonce:
/// 4 zero bytes followed by 8-byte little-endian counter.
std::array<std::uint8_t, kAeadNonceSize> encodeNoiseNonce(std::uint64_t counter) noexcept {
    std::array<std::uint8_t, kAeadNonceSize> nonce{};
    for (std::size_t i = 0; i < 8; ++i) {
        nonce[4 + i] = static_cast<std::uint8_t>((counter >> (8 * i)) & 0xFFu);
    }
    return nonce;
}

Result<void> chachaSeal(const std::uint8_t key[kAeadKeySize],
                        const std::uint8_t nonce[kAeadNonceSize], std::span<const std::uint8_t> aad,
                        std::span<const std::uint8_t> plaintext, std::uint8_t* ciphertextOut,
                        std::uint8_t tagOut[kAeadTagSize]) {
    constexpr auto kMaxInt = static_cast<std::size_t>(std::numeric_limits<int>::max());
    if (aad.size() > kMaxInt || plaintext.size() > kMaxInt) {
        return Error{ErrorCode::InvalidArgument, "AEAD input exceeds OpenSSL int size limit"};
    }

    CipherPtr cipher(EVP_CIPHER_fetch(nullptr, "ChaCha20-Poly1305", nullptr));
    if (!cipher) {
        return Error{ErrorCode::InternalError,
                     opensslErrorString("EVP_CIPHER_fetch ChaCha20-Poly1305")};
    }
    CipherCtxPtr ctx(EVP_CIPHER_CTX_new());
    if (!ctx) {
        return Error{ErrorCode::InternalError, opensslErrorString("EVP_CIPHER_CTX_new")};
    }
    if (EVP_EncryptInit_ex2(ctx.get(), cipher.get(), key, nonce, nullptr) != 1) {
        return Error{ErrorCode::InternalError, opensslErrorString("EVP_EncryptInit_ex2")};
    }

    int outl = 0;
    if (!aad.empty()) {
        if (EVP_EncryptUpdate(ctx.get(), nullptr, &outl, aad.data(),
                              static_cast<int>(aad.size())) != 1) {
            return Error{ErrorCode::InternalError, opensslErrorString("EVP_EncryptUpdate AAD")};
        }
    }
    int ctWritten = 0;
    if (!plaintext.empty()) {
        if (EVP_EncryptUpdate(ctx.get(), ciphertextOut, &ctWritten, plaintext.data(),
                              static_cast<int>(plaintext.size())) != 1) {
            return Error{ErrorCode::InternalError, opensslErrorString("EVP_EncryptUpdate PT")};
        }
    }
    int finl = 0;
    std::uint8_t dummyFinal = 0;
    std::uint8_t* finalDst = ciphertextOut != nullptr ? (ciphertextOut + ctWritten) : &dummyFinal;
    if (EVP_EncryptFinal_ex(ctx.get(), finalDst, &finl) != 1) {
        return Error{ErrorCode::InternalError, opensslErrorString("EVP_EncryptFinal_ex")};
    }
    if (EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_AEAD_GET_TAG, static_cast<int>(kAeadTagSize),
                            tagOut) != 1) {
        return Error{ErrorCode::InternalError, opensslErrorString("EVP_CTRL_AEAD_GET_TAG")};
    }
    return {};
}

Result<void> chachaOpen(const std::uint8_t key[kAeadKeySize],
                        const std::uint8_t nonce[kAeadNonceSize], std::span<const std::uint8_t> aad,
                        std::span<const std::uint8_t> ciphertext,
                        const std::uint8_t tag[kAeadTagSize], std::uint8_t* plaintextOut) {
    constexpr auto kMaxInt = static_cast<std::size_t>(std::numeric_limits<int>::max());
    if (aad.size() > kMaxInt || ciphertext.size() > kMaxInt) {
        return Error{ErrorCode::InvalidArgument, "AEAD input exceeds OpenSSL int size limit"};
    }

    CipherPtr cipher(EVP_CIPHER_fetch(nullptr, "ChaCha20-Poly1305", nullptr));
    if (!cipher) {
        return Error{ErrorCode::InternalError,
                     opensslErrorString("EVP_CIPHER_fetch ChaCha20-Poly1305")};
    }
    CipherCtxPtr ctx(EVP_CIPHER_CTX_new());
    if (!ctx) {
        return Error{ErrorCode::InternalError, opensslErrorString("EVP_CIPHER_CTX_new")};
    }
    if (EVP_DecryptInit_ex2(ctx.get(), cipher.get(), key, nonce, nullptr) != 1) {
        return Error{ErrorCode::InternalError, opensslErrorString("EVP_DecryptInit_ex2")};
    }

    int outl = 0;
    if (!aad.empty()) {
        if (EVP_DecryptUpdate(ctx.get(), nullptr, &outl, aad.data(),
                              static_cast<int>(aad.size())) != 1) {
            return Error{ErrorCode::InternalError, opensslErrorString("EVP_DecryptUpdate AAD")};
        }
    }
    int ptWritten = 0;
    if (!ciphertext.empty()) {
        if (EVP_DecryptUpdate(ctx.get(), plaintextOut, &ptWritten, ciphertext.data(),
                              static_cast<int>(ciphertext.size())) != 1) {
            return Error{ErrorCode::InternalError, opensslErrorString("EVP_DecryptUpdate CT")};
        }
    }
    if (EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_AEAD_SET_TAG, static_cast<int>(kAeadTagSize),
                            const_cast<std::uint8_t*>(tag)) != 1) {
        return Error{ErrorCode::InternalError, opensslErrorString("EVP_CTRL_AEAD_SET_TAG")};
    }
    int finl = 0;
    std::uint8_t dummyFinal = 0;
    std::uint8_t* finalDst = plaintextOut != nullptr ? (plaintextOut + ptWritten) : &dummyFinal;
    if (EVP_DecryptFinal_ex(ctx.get(), finalDst, &finl) != 1) {
        ERR_clear_error();
        if (plaintextOut != nullptr && !ciphertext.empty()) {
            OPENSSL_cleanse(plaintextOut, ciphertext.size());
        }
        return Error{ErrorCode::Unauthorized,
                     "ChaCha20-Poly1305 authentication tag verification failed"};
    }
    return {};
}

#if OPENSSL_VERSION_NUMBER >= 0x30500000L

Result<PkeyPtr> keygenAlgorithm(const char* algorithm) {
    EVP_PKEY* raw = EVP_PKEY_Q_keygen(nullptr, nullptr, algorithm);
    if (raw == nullptr) {
        return Error{ErrorCode::InternalError, opensslErrorString(algorithm)};
    }
    return PkeyPtr(raw);
}

Result<void> extractOctetParam(EVP_PKEY* pkey, const char* paramName, std::span<std::uint8_t> out) {
    std::size_t len = 0;
    if (EVP_PKEY_get_octet_string_param(pkey, paramName, nullptr, 0, &len) != 1) {
        return Error{ErrorCode::InternalError,
                     opensslErrorString("EVP_PKEY_get_octet_string_param len")};
    }
    if (len != out.size()) {
        return Error{ErrorCode::InternalError, std::string("Unexpected ") + paramName +
                                                   " length: got " + std::to_string(len) +
                                                   ", expected " + std::to_string(out.size())};
    }
    if (EVP_PKEY_get_octet_string_param(pkey, paramName, out.data(), out.size(), &len) != 1 ||
        len != out.size()) {
        return Error{ErrorCode::InternalError,
                     opensslErrorString("EVP_PKEY_get_octet_string_param")};
    }
    return {};
}

Result<PkeyPtr> loadPublicKey(const char* algorithm, std::span<const std::uint8_t> pubBytes) {
    EVP_PKEY* raw = EVP_PKEY_new_raw_public_key_ex(nullptr, algorithm, nullptr, pubBytes.data(),
                                                   pubBytes.size());
    if (raw != nullptr) {
        return PkeyPtr(raw);
    }
    ERR_clear_error();

    PkeyCtxPtr ctx(EVP_PKEY_CTX_new_from_name(nullptr, algorithm, nullptr));
    if (!ctx) {
        return Error{ErrorCode::InvalidArgument,
                     opensslErrorString("EVP_PKEY_CTX_new_from_name pub")};
    }
    if (EVP_PKEY_fromdata_init(ctx.get()) != 1) {
        return Error{ErrorCode::InvalidArgument, opensslErrorString("EVP_PKEY_fromdata_init pub")};
    }
    OSSL_PARAM params[2] = {
        OSSL_PARAM_construct_octet_string(
            OSSL_PKEY_PARAM_PUB_KEY, const_cast<std::uint8_t*>(pubBytes.data()), pubBytes.size()),
        OSSL_PARAM_construct_end(),
    };
    if (EVP_PKEY_fromdata(ctx.get(), &raw, EVP_PKEY_PUBLIC_KEY, params) != 1 || raw == nullptr) {
        return Error{ErrorCode::InvalidArgument, opensslErrorString("EVP_PKEY_fromdata pub")};
    }
    return PkeyPtr(raw);
}

Result<PkeyPtr> loadPrivateKey(const char* algorithm, std::span<const std::uint8_t> privBytes) {
    EVP_PKEY* raw = EVP_PKEY_new_raw_private_key_ex(nullptr, algorithm, nullptr, privBytes.data(),
                                                    privBytes.size());
    if (raw != nullptr) {
        return PkeyPtr(raw);
    }
    ERR_clear_error();

    PkeyCtxPtr ctx(EVP_PKEY_CTX_new_from_name(nullptr, algorithm, nullptr));
    if (!ctx) {
        return Error{ErrorCode::InvalidArgument,
                     opensslErrorString("EVP_PKEY_CTX_new_from_name priv")};
    }
    if (EVP_PKEY_fromdata_init(ctx.get()) != 1) {
        return Error{ErrorCode::InvalidArgument, opensslErrorString("EVP_PKEY_fromdata_init priv")};
    }
    OSSL_PARAM params[2] = {
        OSSL_PARAM_construct_octet_string(OSSL_PKEY_PARAM_PRIV_KEY,
                                          const_cast<std::uint8_t*>(privBytes.data()),
                                          privBytes.size()),
        OSSL_PARAM_construct_end(),
    };
    if (EVP_PKEY_fromdata(ctx.get(), &raw, EVP_PKEY_KEYPAIR, params) != 1 || raw == nullptr) {
        return Error{ErrorCode::InvalidArgument, opensslErrorString("EVP_PKEY_fromdata priv")};
    }
    return PkeyPtr(raw);
}

Result<void> x25519Derive(EVP_PKEY* priv, EVP_PKEY* peerPub, std::uint8_t out[kSharedSecretSize]) {
    PkeyCtxPtr ctx(EVP_PKEY_CTX_new_from_pkey(nullptr, priv, nullptr));
    if (!ctx) {
        return Error{ErrorCode::InternalError, opensslErrorString("x25519 ctx")};
    }
    if (EVP_PKEY_derive_init(ctx.get()) != 1) {
        return Error{ErrorCode::InternalError, opensslErrorString("x25519 derive_init")};
    }
    if (EVP_PKEY_derive_set_peer(ctx.get(), peerPub) != 1) {
        return Error{ErrorCode::InvalidArgument, opensslErrorString("x25519 set_peer")};
    }
    std::size_t len = kSharedSecretSize;
    if (EVP_PKEY_derive(ctx.get(), out, &len) != 1 || len != kSharedSecretSize) {
        return Error{ErrorCode::InternalError, opensslErrorString("x25519 derive")};
    }
    return {};
}

Result<void> mlKemEncapsulate(EVP_PKEY* peerPub,
                              std::array<std::uint8_t, kMlKem768CiphertextSize>& ctOut,
                              std::uint8_t ssOut[kSharedSecretSize]) {
    PkeyCtxPtr ctx(EVP_PKEY_CTX_new_from_pkey(nullptr, peerPub, nullptr));
    if (!ctx) {
        return Error{ErrorCode::InternalError, opensslErrorString("mlkem encaps ctx")};
    }
    if (EVP_PKEY_encapsulate_init(ctx.get(), nullptr) != 1) {
        return Error{ErrorCode::InternalError, opensslErrorString("mlkem encaps init")};
    }
    std::size_t ctLen = ctOut.size();
    std::size_t ssLen = kSharedSecretSize;
    if (EVP_PKEY_encapsulate(ctx.get(), ctOut.data(), &ctLen, ssOut, &ssLen) != 1 ||
        ctLen != kMlKem768CiphertextSize || ssLen != kSharedSecretSize) {
        return Error{ErrorCode::InternalError, opensslErrorString("mlkem encapsulate")};
    }
    return {};
}

Result<void> mlKemDecapsulate(EVP_PKEY* priv, std::span<const std::uint8_t> ct,
                              std::uint8_t ssOut[kSharedSecretSize]) {
    if (ct.size() != kMlKem768CiphertextSize) {
        return Error{ErrorCode::InvalidArgument, "Invalid ML-KEM-768 ciphertext size"};
    }
    PkeyCtxPtr ctx(EVP_PKEY_CTX_new_from_pkey(nullptr, priv, nullptr));
    if (!ctx) {
        return Error{ErrorCode::InternalError, opensslErrorString("mlkem decaps ctx")};
    }
    if (EVP_PKEY_decapsulate_init(ctx.get(), nullptr) != 1) {
        return Error{ErrorCode::InternalError, opensslErrorString("mlkem decaps init")};
    }
    std::size_t ssLen = kSharedSecretSize;
    if (EVP_PKEY_decapsulate(ctx.get(), ssOut, &ssLen, ct.data(), ct.size()) != 1 ||
        ssLen != kSharedSecretSize) {
        return Error{ErrorCode::InternalError, opensslErrorString("mlkem decapsulate")};
    }
    return {};
}

Result<void> sha256Mix(std::array<std::uint8_t, kHandshakeHashSize>& h,
                       std::span<const std::uint8_t> data) {
    MdCtxPtr mctx(EVP_MD_CTX_new());
    if (!mctx) {
        return Error{ErrorCode::InternalError, opensslErrorString("EVP_MD_CTX_new")};
    }
    if (EVP_DigestInit_ex(mctx.get(), EVP_sha256(), nullptr) != 1 ||
        EVP_DigestUpdate(mctx.get(), h.data(), h.size()) != 1 ||
        (!data.empty() && EVP_DigestUpdate(mctx.get(), data.data(), data.size()) != 1)) {
        return Error{ErrorCode::InternalError, opensslErrorString("SHA256 update")};
    }
    unsigned int outl = static_cast<unsigned int>(h.size());
    if (EVP_DigestFinal_ex(mctx.get(), h.data(), &outl) != 1 || outl != h.size()) {
        return Error{ErrorCode::InternalError, opensslErrorString("SHA256 final")};
    }
    return {};
}

Result<void> hkdfSha256(std::span<const std::uint8_t> ikm, std::span<const std::uint8_t> salt,
                        std::string_view info, std::span<std::uint8_t> out) {
    KdfPtr kdf(EVP_KDF_fetch(nullptr, "HKDF", nullptr));
    if (!kdf) {
        return Error{ErrorCode::InternalError, opensslErrorString("EVP_KDF_fetch HKDF")};
    }
    KdfCtxPtr kctx(EVP_KDF_CTX_new(kdf.get()));
    if (!kctx) {
        return Error{ErrorCode::InternalError, opensslErrorString("EVP_KDF_CTX_new")};
    }
    char digest[] = "SHA256";
    OSSL_PARAM params[5];
    int idx = 0;
    params[idx++] = OSSL_PARAM_construct_utf8_string(OSSL_KDF_PARAM_DIGEST, digest, 0);
    params[idx++] = OSSL_PARAM_construct_octet_string(
        OSSL_KDF_PARAM_KEY, const_cast<std::uint8_t*>(ikm.data()), ikm.size());
    if (!salt.empty()) {
        params[idx++] = OSSL_PARAM_construct_octet_string(
            OSSL_KDF_PARAM_SALT, const_cast<std::uint8_t*>(salt.data()), salt.size());
    }
    if (!info.empty()) {
        params[idx++] = OSSL_PARAM_construct_octet_string(
            OSSL_KDF_PARAM_INFO, const_cast<void*>(static_cast<const void*>(info.data())),
            info.size());
    }
    params[idx++] = OSSL_PARAM_construct_end();

    if (EVP_KDF_derive(kctx.get(), out.data(), out.size(), params) != 1) {
        return Error{ErrorCode::InternalError, opensslErrorString("EVP_KDF_derive HKDF")};
    }
    return {};
}

Result<std::array<std::uint8_t, kHandshakeHashSize>>
computeBaseTranscriptHash(const HybridPublicKey& initiatorStaticPub,
                          const HybridPublicKey& responderStaticPub) {
    std::array<std::uint8_t, kHandshakeHashSize> h{};
    auto protoBytes = std::span<const std::uint8_t>(
        reinterpret_cast<const std::uint8_t*>(kProtocolName.data()), kProtocolName.size());
    if (auto r = sha256Mix(h, protoBytes); !r) {
        return r.error();
    }
    if (auto r = sha256Mix(h, initiatorStaticPub.x25519); !r) {
        return r.error();
    }
    if (auto r = sha256Mix(h, initiatorStaticPub.mlKem768); !r) {
        return r.error();
    }
    if (auto r = sha256Mix(h, responderStaticPub.x25519); !r) {
        return r.error();
    }
    if (auto r = sha256Mix(h, responderStaticPub.mlKem768); !r) {
        return r.error();
    }
    return h;
}

#endif // OPENSSL_VERSION_NUMBER >= 0x30500000L

} // namespace

bool isPqNoiseSupported() noexcept {
#if OPENSSL_VERSION_NUMBER >= 0x30500000L
    return true;
#else
    return false;
#endif
}

// ============================================================================
// HybridPublicKey
// ============================================================================

std::array<std::uint8_t, kHybridPublicKeySize> HybridPublicKey::toBytes() const noexcept {
    std::array<std::uint8_t, kHybridPublicKeySize> out{};
    std::memcpy(out.data(), x25519.data(), kX25519PublicKeySize);
    std::memcpy(out.data() + kX25519PublicKeySize, mlKem768.data(), kMlKem768PublicKeySize);
    return out;
}

Result<HybridPublicKey> HybridPublicKey::fromBytes(std::span<const std::uint8_t> bytes) {
    if (bytes.size() != kHybridPublicKeySize) {
        return Error{ErrorCode::InvalidArgument,
                     "Invalid HybridPublicKey wire size: expected 1216 bytes"};
    }
    HybridPublicKey key;
    std::memcpy(key.x25519.data(), bytes.data(), kX25519PublicKeySize);
    std::memcpy(key.mlKem768.data(), bytes.data() + kX25519PublicKeySize, kMlKem768PublicKeySize);
    return key;
}

// ============================================================================
// HybridStaticKeyPair
// ============================================================================

HybridStaticKeyPair::~HybridStaticKeyPair() {
    cleanse();
}

HybridStaticKeyPair::HybridStaticKeyPair(HybridStaticKeyPair&& other) noexcept
    : publicKey_(other.publicKey_), x25519Private_(other.x25519Private_),
      mlKem768Private_(other.mlKem768Private_), valid_(other.valid_) {
    other.cleanse();
}

HybridStaticKeyPair& HybridStaticKeyPair::operator=(HybridStaticKeyPair&& other) noexcept {
    if (this != &other) {
        cleanse();
        publicKey_ = other.publicKey_;
        x25519Private_ = other.x25519Private_;
        mlKem768Private_ = other.mlKem768Private_;
        valid_ = other.valid_;
        other.cleanse();
    }
    return *this;
}

void HybridStaticKeyPair::cleanse() noexcept {
    OPENSSL_cleanse(x25519Private_.data(), x25519Private_.size());
    OPENSSL_cleanse(mlKem768Private_.data(), mlKem768Private_.size());
    OPENSSL_cleanse(publicKey_.x25519.data(), publicKey_.x25519.size());
    OPENSSL_cleanse(publicKey_.mlKem768.data(), publicKey_.mlKem768.size());
    valid_ = false;
}

std::vector<std::uint8_t> HybridStaticKeyPair::serializePrivate() const {
    if (!valid_) {
        return {};
    }
    std::vector<std::uint8_t> out(kHybridPrivateKeySize);
    std::memcpy(out.data(), x25519Private_.data(), kX25519PrivateKeySize);
    std::memcpy(out.data() + kX25519PrivateKeySize, mlKem768Private_.data(),
                kMlKem768PrivateKeySize);
    return out;
}

Result<HybridStaticKeyPair> HybridStaticKeyPair::generate() {
#if OPENSSL_VERSION_NUMBER >= 0x30500000L
    auto xKey = keygenAlgorithm("X25519");
    if (!xKey) {
        return xKey.error();
    }
    auto kemKey = keygenAlgorithm("ML-KEM-768");
    if (!kemKey) {
        return kemKey.error();
    }

    HybridStaticKeyPair kp;
    if (auto r =
            extractOctetParam(xKey.value().get(), OSSL_PKEY_PARAM_PUB_KEY, kp.publicKey_.x25519);
        !r) {
        return r.error();
    }
    if (auto r = extractOctetParam(xKey.value().get(), OSSL_PKEY_PARAM_PRIV_KEY, kp.x25519Private_);
        !r) {
        return r.error();
    }
    if (auto r = extractOctetParam(kemKey.value().get(), OSSL_PKEY_PARAM_PUB_KEY,
                                   kp.publicKey_.mlKem768);
        !r) {
        return r.error();
    }
    if (auto r =
            extractOctetParam(kemKey.value().get(), OSSL_PKEY_PARAM_PRIV_KEY, kp.mlKem768Private_);
        !r) {
        return r.error();
    }
    kp.valid_ = true;
    return kp;
#else
    return Error{ErrorCode::NotSupported, kNotSupportedMsg};
#endif
}

Result<HybridStaticKeyPair>
HybridStaticKeyPair::fromPrivateBytes(std::span<const std::uint8_t> bytes) {
#if OPENSSL_VERSION_NUMBER >= 0x30500000L
    if (bytes.size() != kHybridPrivateKeySize) {
        return Error{ErrorCode::InvalidArgument,
                     "Invalid HybridStaticKeyPair private wire size: expected 2432 bytes"};
    }
    auto xPrivSpan = bytes.subspan(0, kX25519PrivateKeySize);
    auto kemPrivSpan = bytes.subspan(kX25519PrivateKeySize, kMlKem768PrivateKeySize);

    auto xKey = loadPrivateKey("X25519", xPrivSpan);
    if (!xKey) {
        return xKey.error();
    }
    auto kemKey = loadPrivateKey("ML-KEM-768", kemPrivSpan);
    if (!kemKey) {
        return kemKey.error();
    }

    HybridStaticKeyPair kp;
    std::memcpy(kp.x25519Private_.data(), xPrivSpan.data(), kX25519PrivateKeySize);
    std::memcpy(kp.mlKem768Private_.data(), kemPrivSpan.data(), kMlKem768PrivateKeySize);

    if (auto r =
            extractOctetParam(xKey.value().get(), OSSL_PKEY_PARAM_PUB_KEY, kp.publicKey_.x25519);
        !r) {
        return r.error();
    }
    if (auto r = extractOctetParam(kemKey.value().get(), OSSL_PKEY_PARAM_PUB_KEY,
                                   kp.publicKey_.mlKem768);
        !r) {
        return r.error();
    }
    kp.valid_ = true;
    return kp;
#else
    (void)bytes;
    return Error{ErrorCode::NotSupported, kNotSupportedMsg};
#endif
}

// ============================================================================
// TransportState
// ============================================================================

TransportState::~TransportState() {
    cleanse();
}

TransportState::TransportState(TransportState&& other) noexcept
    : txKey_(other.txKey_), rxKey_(other.rxKey_), handshakeHash_(other.handshakeHash_),
      txNonce_(other.txNonce_), rxNonce_(other.rxNonce_), valid_(other.valid_) {
    other.cleanse();
}

TransportState& TransportState::operator=(TransportState&& other) noexcept {
    if (this != &other) {
        cleanse();
        txKey_ = other.txKey_;
        rxKey_ = other.rxKey_;
        handshakeHash_ = other.handshakeHash_;
        txNonce_ = other.txNonce_;
        rxNonce_ = other.rxNonce_;
        valid_ = other.valid_;
        other.cleanse();
    }
    return *this;
}

void TransportState::cleanse() noexcept {
    OPENSSL_cleanse(txKey_.data(), txKey_.size());
    OPENSSL_cleanse(rxKey_.data(), rxKey_.size());
    OPENSSL_cleanse(handshakeHash_.data(), handshakeHash_.size());
    txNonce_ = 0;
    rxNonce_ = 0;
    valid_ = false;
}

TransportState
TransportState::fromKeys(const std::array<std::uint8_t, kAeadKeySize>& txKey,
                         const std::array<std::uint8_t, kAeadKeySize>& rxKey,
                         const std::array<std::uint8_t, kHandshakeHashSize>& handshakeHash,
                         std::uint64_t initialTxNonce, std::uint64_t initialRxNonce) noexcept {
    TransportState state;
    state.txKey_ = txKey;
    state.rxKey_ = rxKey;
    state.handshakeHash_ = handshakeHash;
    state.txNonce_ = initialTxNonce;
    state.rxNonce_ = initialRxNonce;
    state.valid_ = true;
    return state;
}

Result<std::vector<std::uint8_t>>
TransportState::encryptFrame(std::span<const std::uint8_t> plaintext,
                             std::span<const std::uint8_t> aad) {
    if (!valid_) {
        return Error{ErrorCode::InvalidState, "TransportState is not initialized"};
    }
    if (txNonce_ == std::numeric_limits<std::uint64_t>::max()) {
        return Error{ErrorCode::ResourceExhausted, "TransportState TX nonce counter exhausted"};
    }

    const auto nonce = encodeNoiseNonce(txNonce_);
    std::vector<std::uint8_t> frame(plaintext.size() + kAeadTagSize);
    auto* ctPtr = plaintext.empty() ? nullptr : frame.data();
    auto* tagPtr = frame.data() + plaintext.size();

    if (auto r = chachaSeal(txKey_.data(), nonce.data(), aad, plaintext, ctPtr, tagPtr); !r) {
        return r.error();
    }
    ++txNonce_;
    return frame;
}

Result<std::vector<std::uint8_t>>
TransportState::decryptFrame(std::span<const std::uint8_t> ciphertextWithTag,
                             std::span<const std::uint8_t> aad) {
    if (!valid_) {
        return Error{ErrorCode::InvalidState, "TransportState is not initialized"};
    }
    if (rxNonce_ == std::numeric_limits<std::uint64_t>::max()) {
        return Error{ErrorCode::ResourceExhausted, "TransportState RX nonce counter exhausted"};
    }
    if (ciphertextWithTag.size() < kAeadTagSize) {
        return Error{ErrorCode::InvalidArgument, "Transport frame shorter than 16-byte AEAD tag"};
    }

    const std::size_t ptLen = ciphertextWithTag.size() - kAeadTagSize;
    const auto ctSpan = ciphertextWithTag.subspan(0, ptLen);
    const auto* tagPtr = ciphertextWithTag.data() + ptLen;

    const auto nonce = encodeNoiseNonce(rxNonce_);
    std::vector<std::uint8_t> plaintext(ptLen);
    auto* ptPtr = ptLen == 0 ? nullptr : plaintext.data();

    if (auto r = chachaOpen(rxKey_.data(), nonce.data(), aad, ctSpan, tagPtr, ptPtr); !r) {
        return r.error();
    }
    ++rxNonce_;
    return plaintext;
}

// ============================================================================
// PqNoiseInitiator
// ============================================================================

struct PqNoiseInitiator::Impl {
    PkeyPtr localStaticX;
    PkeyPtr localStaticKem;
    PkeyPtr ephemeralX;
    PkeyPtr ephemeralKem;
    std::array<std::uint8_t, kSharedSecretSize> ck{};
    std::array<std::uint8_t, kHandshakeHashSize> h{};
    bool awaitingMessage2{false};

    ~Impl() { cleanse(); }

    void cleanse() noexcept {
        localStaticX.reset();
        localStaticKem.reset();
        ephemeralX.reset();
        ephemeralKem.reset();
        OPENSSL_cleanse(ck.data(), ck.size());
        OPENSSL_cleanse(h.data(), h.size());
        awaitingMessage2 = false;
    }
};

PqNoiseInitiator::PqNoiseInitiator() : impl_(std::make_unique<Impl>()) {}
PqNoiseInitiator::~PqNoiseInitiator() = default;
PqNoiseInitiator::PqNoiseInitiator(PqNoiseInitiator&& other) noexcept = default;
PqNoiseInitiator& PqNoiseInitiator::operator=(PqNoiseInitiator&& other) noexcept = default;

Result<std::vector<std::uint8_t>>
PqNoiseInitiator::createMessage1(const HybridStaticKeyPair& localStatic,
                                 const HybridPublicKey& remoteStaticPub) {
#if OPENSSL_VERSION_NUMBER >= 0x30500000L
    if (!impl_) {
        impl_ = std::make_unique<Impl>();
    }
    impl_->cleanse();

    if (!localStatic.valid()) {
        return Error{ErrorCode::InvalidArgument, "Initiator local static keypair is not valid"};
    }

    auto initStaticX = loadPrivateKey("X25519", localStatic.x25519Private());
    if (!initStaticX) {
        return initStaticX.error();
    }
    auto initStaticKem = loadPrivateKey("ML-KEM-768", localStatic.mlKem768Private());
    if (!initStaticKem) {
        return initStaticKem.error();
    }
    auto respStaticX = loadPublicKey("X25519", remoteStaticPub.x25519);
    if (!respStaticX) {
        return respStaticX.error();
    }
    auto respStaticKem = loadPublicKey("ML-KEM-768", remoteStaticPub.mlKem768);
    if (!respStaticKem) {
        return respStaticKem.error();
    }

    auto baseH = computeBaseTranscriptHash(localStatic.publicKey(), remoteStaticPub);
    if (!baseH) {
        return baseH.error();
    }
    auto h = baseH.value();
    auto ck = baseH.value();
    ScopedCleanse cleanseH(h.data(), h.size());
    ScopedCleanse cleanseCk(ck.data(), ck.size());

    auto ephX = keygenAlgorithm("X25519");
    if (!ephX) {
        return ephX.error();
    }
    auto ephKem = keygenAlgorithm("ML-KEM-768");
    if (!ephKem) {
        return ephKem.error();
    }

    std::array<std::uint8_t, kX25519PublicKeySize> ephXPub{};
    std::array<std::uint8_t, kMlKem768PublicKeySize> ephKemPub{};
    if (auto r = extractOctetParam(ephX.value().get(), OSSL_PKEY_PARAM_PUB_KEY, ephXPub); !r) {
        return r.error();
    }
    if (auto r = extractOctetParam(ephKem.value().get(), OSSL_PKEY_PARAM_PUB_KEY, ephKemPub); !r) {
        return r.error();
    }

    std::array<std::uint8_t, 96> ikm1{};
    ScopedCleanse cleanseIkm1(ikm1.data(), ikm1.size());

    if (auto r = x25519Derive(ephX.value().get(), respStaticX.value().get(), ikm1.data()); !r) {
        return r.error();
    }
    if (auto r =
            x25519Derive(initStaticX.value().get(), respStaticX.value().get(), ikm1.data() + 32);
        !r) {
        return r.error();
    }
    std::array<std::uint8_t, kMlKem768CiphertextSize> ctRs{};
    if (auto r = mlKemEncapsulate(respStaticKem.value().get(), ctRs, ikm1.data() + 64); !r) {
        return r.error();
    }

    if (auto r = sha256Mix(h, ephXPub); !r) {
        return r.error();
    }
    if (auto r = sha256Mix(h, ephKemPub); !r) {
        return r.error();
    }
    if (auto r = sha256Mix(h, ctRs); !r) {
        return r.error();
    }

    std::array<std::uint8_t, 64> ckK1{};
    ScopedCleanse cleanseCkK1(ckK1.data(), ckK1.size());
    if (auto r = hkdfSha256(ikm1, ck, kMixInfo, ckK1); !r) {
        return r.error();
    }
    std::memcpy(ck.data(), ckK1.data(), kSharedSecretSize);

    std::array<std::uint8_t, kAeadTagSize> tag1{};
    if (auto r = chachaSeal(ckK1.data() + 32, kZeroNonce.data(), h, {}, nullptr, tag1.data()); !r) {
        return r.error();
    }
    if (auto r = sha256Mix(h, tag1); !r) {
        return r.error();
    }

    std::vector<std::uint8_t> msg1(kPqkkMessage1Size);
    std::size_t off = 0;
    std::memcpy(msg1.data() + off, ephXPub.data(), ephXPub.size());
    off += ephXPub.size();
    std::memcpy(msg1.data() + off, ephKemPub.data(), ephKemPub.size());
    off += ephKemPub.size();
    std::memcpy(msg1.data() + off, ctRs.data(), ctRs.size());
    off += ctRs.size();
    std::memcpy(msg1.data() + off, tag1.data(), tag1.size());

    impl_->localStaticX = std::move(initStaticX.value());
    impl_->localStaticKem = std::move(initStaticKem.value());
    impl_->ephemeralX = std::move(ephX.value());
    impl_->ephemeralKem = std::move(ephKem.value());
    impl_->ck = ck;
    impl_->h = h;
    impl_->awaitingMessage2 = true;

    return msg1;
#else
    (void)localStatic;
    (void)remoteStaticPub;
    return Error{ErrorCode::NotSupported, kNotSupportedMsg};
#endif
}

Result<TransportState> PqNoiseInitiator::processMessage2(std::span<const std::uint8_t> msg2) {
#if OPENSSL_VERSION_NUMBER >= 0x30500000L
    if (!impl_ || !impl_->awaitingMessage2) {
        return Error{ErrorCode::InvalidState, "PqNoiseInitiator has no pending handshake state"};
    }

    // Ensure ephemeral state is unconditionally zeroized when processMessage2 returns.
    struct StateCleaner {
        Impl* impl;
        ~StateCleaner() { impl->cleanse(); }
    } cleaner{impl_.get()};

    if (msg2.size() != kPqkkMessage2Size) {
        return Error{ErrorCode::InvalidArgument, "Invalid PQKK msg2 size: expected 2224 bytes"};
    }

    const auto respEphXSpan = msg2.subspan(0, kX25519PublicKeySize);
    const auto ctIeSpan = msg2.subspan(kX25519PublicKeySize, kMlKem768CiphertextSize);
    const auto ctIsSpan =
        msg2.subspan(kX25519PublicKeySize + kMlKem768CiphertextSize, kMlKem768CiphertextSize);
    const auto tag2Span =
        msg2.subspan(kX25519PublicKeySize + 2 * kMlKem768CiphertextSize, kAeadTagSize);

    auto respEphX = loadPublicKey("X25519", respEphXSpan);
    if (!respEphX) {
        return respEphX.error();
    }

    std::array<std::uint8_t, 128> ikm2{};
    ScopedCleanse cleanseIkm2(ikm2.data(), ikm2.size());

    if (auto r = x25519Derive(impl_->ephemeralX.get(), respEphX.value().get(), ikm2.data()); !r) {
        return r.error();
    }
    if (auto r = x25519Derive(impl_->localStaticX.get(), respEphX.value().get(), ikm2.data() + 32);
        !r) {
        return r.error();
    }
    if (auto r = mlKemDecapsulate(impl_->ephemeralKem.get(), ctIeSpan, ikm2.data() + 64); !r) {
        return r.error();
    }
    if (auto r = mlKemDecapsulate(impl_->localStaticKem.get(), ctIsSpan, ikm2.data() + 96); !r) {
        return r.error();
    }

    auto h = impl_->h;
    auto ck = impl_->ck;
    ScopedCleanse cleanseH(h.data(), h.size());
    ScopedCleanse cleanseCk(ck.data(), ck.size());

    if (auto r = sha256Mix(h, respEphXSpan); !r) {
        return r.error();
    }
    if (auto r = sha256Mix(h, ctIeSpan); !r) {
        return r.error();
    }
    if (auto r = sha256Mix(h, ctIsSpan); !r) {
        return r.error();
    }

    std::array<std::uint8_t, 64> ckK2{};
    ScopedCleanse cleanseCkK2(ckK2.data(), ckK2.size());
    if (auto r = hkdfSha256(ikm2, ck, kMixInfo, ckK2); !r) {
        return r.error();
    }
    std::memcpy(ck.data(), ckK2.data(), kSharedSecretSize);

    if (auto r = chachaOpen(ckK2.data() + 32, kZeroNonce.data(), h, {}, tag2Span.data(), nullptr);
        !r) {
        return Error{ErrorCode::Unauthorized, "PQKK msg2 authentication failed"};
    }
    if (auto r = sha256Mix(h, tag2Span); !r) {
        return r.error();
    }

    std::array<std::uint8_t, 64> splitKeys{};
    ScopedCleanse cleanseSplit(splitKeys.data(), splitKeys.size());
    if (auto r = hkdfSha256(ck, h, kSplitInfo, splitKeys); !r) {
        return r.error();
    }

    std::array<std::uint8_t, kAeadKeySize> txKey{};
    std::array<std::uint8_t, kAeadKeySize> rxKey{};
    ScopedCleanse cleanseTx(txKey.data(), txKey.size());
    ScopedCleanse cleanseRx(rxKey.data(), rxKey.size());
    std::memcpy(txKey.data(), splitKeys.data(), kAeadKeySize);      // initiator -> responder
    std::memcpy(rxKey.data(), splitKeys.data() + 32, kAeadKeySize); // responder -> initiator

    return TransportState::fromKeys(txKey, rxKey, h);
#else
    (void)msg2;
    return Error{ErrorCode::NotSupported, kNotSupportedMsg};
#endif
}

// ============================================================================
// PqNoiseResponder
// ============================================================================

Result<ResponderHandshakeResult>
PqNoiseResponder::processMessage1AndCreateMessage2(const HybridStaticKeyPair& localStatic,
                                                   const HybridPublicKey& remoteStaticPub,
                                                   std::span<const std::uint8_t> msg1) {
#if OPENSSL_VERSION_NUMBER >= 0x30500000L
    if (!localStatic.valid()) {
        return Error{ErrorCode::InvalidArgument, "Responder local static keypair is not valid"};
    }
    if (msg1.size() != kPqkkMessage1Size) {
        return Error{ErrorCode::InvalidArgument, "Invalid PQKK msg1 size: expected 2320 bytes"};
    }

    auto respStaticX = loadPrivateKey("X25519", localStatic.x25519Private());
    if (!respStaticX) {
        return respStaticX.error();
    }
    auto respStaticKem = loadPrivateKey("ML-KEM-768", localStatic.mlKem768Private());
    if (!respStaticKem) {
        return respStaticKem.error();
    }
    auto initStaticX = loadPublicKey("X25519", remoteStaticPub.x25519);
    if (!initStaticX) {
        return initStaticX.error();
    }
    auto initStaticKem = loadPublicKey("ML-KEM-768", remoteStaticPub.mlKem768);
    if (!initStaticKem) {
        return initStaticKem.error();
    }

    auto baseH = computeBaseTranscriptHash(remoteStaticPub, localStatic.publicKey());
    if (!baseH) {
        return baseH.error();
    }
    auto h = baseH.value();
    auto ck = baseH.value();
    ScopedCleanse cleanseH(h.data(), h.size());
    ScopedCleanse cleanseCk(ck.data(), ck.size());

    const auto ieXSpan = msg1.subspan(0, kX25519PublicKeySize);
    const auto ieKemSpan = msg1.subspan(kX25519PublicKeySize, kMlKem768PublicKeySize);
    const auto ctRsSpan =
        msg1.subspan(kX25519PublicKeySize + kMlKem768PublicKeySize, kMlKem768CiphertextSize);
    const auto tag1Span = msg1.subspan(
        kX25519PublicKeySize + kMlKem768PublicKeySize + kMlKem768CiphertextSize, kAeadTagSize);

    auto ieXPub = loadPublicKey("X25519", ieXSpan);
    if (!ieXPub) {
        return ieXPub.error();
    }
    auto ieKemPub = loadPublicKey("ML-KEM-768", ieKemSpan);
    if (!ieKemPub) {
        return ieKemPub.error();
    }

    std::array<std::uint8_t, 96> ikm1{};
    ScopedCleanse cleanseIkm1(ikm1.data(), ikm1.size());

    if (auto r = x25519Derive(respStaticX.value().get(), ieXPub.value().get(), ikm1.data()); !r) {
        return r.error();
    }
    if (auto r =
            x25519Derive(respStaticX.value().get(), initStaticX.value().get(), ikm1.data() + 32);
        !r) {
        return r.error();
    }
    if (auto r = mlKemDecapsulate(respStaticKem.value().get(), ctRsSpan, ikm1.data() + 64); !r) {
        return r.error();
    }

    if (auto r = sha256Mix(h, ieXSpan); !r) {
        return r.error();
    }
    if (auto r = sha256Mix(h, ieKemSpan); !r) {
        return r.error();
    }
    if (auto r = sha256Mix(h, ctRsSpan); !r) {
        return r.error();
    }

    std::array<std::uint8_t, 64> ckK1{};
    ScopedCleanse cleanseCkK1(ckK1.data(), ckK1.size());
    if (auto r = hkdfSha256(ikm1, ck, kMixInfo, ckK1); !r) {
        return r.error();
    }
    std::memcpy(ck.data(), ckK1.data(), kSharedSecretSize);

    if (auto r = chachaOpen(ckK1.data() + 32, kZeroNonce.data(), h, {}, tag1Span.data(), nullptr);
        !r) {
        return Error{ErrorCode::Unauthorized, "PQKK msg1 authentication failed"};
    }
    if (auto r = sha256Mix(h, tag1Span); !r) {
        return r.error();
    }

    // Generate responder ephemeral X25519 key and encapsulate to initiator ephemeral + static KEM
    // keys.
    auto respEphX = keygenAlgorithm("X25519");
    if (!respEphX) {
        return respEphX.error();
    }
    std::array<std::uint8_t, kX25519PublicKeySize> respEphXPub{};
    if (auto r = extractOctetParam(respEphX.value().get(), OSSL_PKEY_PARAM_PUB_KEY, respEphXPub);
        !r) {
        return r.error();
    }

    std::array<std::uint8_t, 128> ikm2{};
    ScopedCleanse cleanseIkm2(ikm2.data(), ikm2.size());

    if (auto r = x25519Derive(respEphX.value().get(), ieXPub.value().get(), ikm2.data()); !r) {
        return r.error();
    }
    if (auto r = x25519Derive(respEphX.value().get(), initStaticX.value().get(), ikm2.data() + 32);
        !r) {
        return r.error();
    }
    std::array<std::uint8_t, kMlKem768CiphertextSize> ctIe{};
    std::array<std::uint8_t, kMlKem768CiphertextSize> ctIs{};
    if (auto r = mlKemEncapsulate(ieKemPub.value().get(), ctIe, ikm2.data() + 64); !r) {
        return r.error();
    }
    if (auto r = mlKemEncapsulate(initStaticKem.value().get(), ctIs, ikm2.data() + 96); !r) {
        return r.error();
    }

    if (auto r = sha256Mix(h, respEphXPub); !r) {
        return r.error();
    }
    if (auto r = sha256Mix(h, ctIe); !r) {
        return r.error();
    }
    if (auto r = sha256Mix(h, ctIs); !r) {
        return r.error();
    }

    std::array<std::uint8_t, 64> ckK2{};
    ScopedCleanse cleanseCkK2(ckK2.data(), ckK2.size());
    if (auto r = hkdfSha256(ikm2, ck, kMixInfo, ckK2); !r) {
        return r.error();
    }
    std::memcpy(ck.data(), ckK2.data(), kSharedSecretSize);

    std::array<std::uint8_t, kAeadTagSize> tag2{};
    if (auto r = chachaSeal(ckK2.data() + 32, kZeroNonce.data(), h, {}, nullptr, tag2.data()); !r) {
        return r.error();
    }
    if (auto r = sha256Mix(h, tag2); !r) {
        return r.error();
    }

    std::array<std::uint8_t, 64> splitKeys{};
    ScopedCleanse cleanseSplit(splitKeys.data(), splitKeys.size());
    if (auto r = hkdfSha256(ck, h, kSplitInfo, splitKeys); !r) {
        return r.error();
    }

    std::array<std::uint8_t, kAeadKeySize> rxKey{};
    std::array<std::uint8_t, kAeadKeySize> txKey{};
    ScopedCleanse cleanseRx(rxKey.data(), rxKey.size());
    ScopedCleanse cleanseTx(txKey.data(), txKey.size());
    std::memcpy(rxKey.data(), splitKeys.data(), kAeadKeySize);      // initiator -> responder
    std::memcpy(txKey.data(), splitKeys.data() + 32, kAeadKeySize); // responder -> initiator

    std::vector<std::uint8_t> msg2(kPqkkMessage2Size);
    std::size_t off = 0;
    std::memcpy(msg2.data() + off, respEphXPub.data(), respEphXPub.size());
    off += respEphXPub.size();
    std::memcpy(msg2.data() + off, ctIe.data(), ctIe.size());
    off += ctIe.size();
    std::memcpy(msg2.data() + off, ctIs.data(), ctIs.size());
    off += ctIs.size();
    std::memcpy(msg2.data() + off, tag2.data(), tag2.size());

    return ResponderHandshakeResult{
        std::move(msg2),
        TransportState::fromKeys(txKey, rxKey, h),
    };
#else
    (void)localStatic;
    (void)remoteStaticPub;
    (void)msg1;
    return Error{ErrorCode::NotSupported, kNotSupportedMsg};
#endif
}

} // namespace yams::crypto
