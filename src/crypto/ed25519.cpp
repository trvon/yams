// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/crypto/ed25519.h>
#include <yams/crypto/encoding.h>

#include <openssl/bio.h>
#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/pem.h>

namespace yams::crypto {
namespace {

struct PrivateBioCleaner {
    BIO* bio{nullptr};
    ~PrivateBioCleaner() noexcept {
        if (bio != nullptr) {
            BUF_MEM* mem = nullptr;
            (void)BIO_ctrl(bio, BIO_C_GET_BUF_MEM_PTR, 0, static_cast<void*>(&mem));
            if (mem != nullptr && mem->data != nullptr && mem->length > 0) {
                OPENSSL_cleanse(mem->data, mem->length);
            }
        }
    }
};

int rejectEncryptedPem(char* buffer, int size, int readWrite, void* userData) {
    (void)buffer;
    (void)size;
    (void)readWrite;
    (void)userData;
    return 0;
}

} // namespace

Result<Ed25519KeyPairPem> generateEd25519KeyPairPem() {
    PkeyCtxPtr keygenCtx(EVP_PKEY_CTX_new_id(EVP_PKEY_ED25519, nullptr));
    EVP_PKEY* rawKey = nullptr;
    if (!keygenCtx || EVP_PKEY_keygen_init(keygenCtx.get()) != 1 ||
        EVP_PKEY_keygen(keygenCtx.get(), &rawKey) != 1 || rawKey == nullptr) {
        return Error{ErrorCode::InternalError, "failed to generate Ed25519 key pair"};
    }
    PkeyPtr key(rawKey);

    BioPtr privBio(BIO_new(BIO_s_mem()));
    PrivateBioCleaner cleanPrivBio{privBio.get()};
    BioPtr pubBio(BIO_new(BIO_s_mem()));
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
    if (privLen <= 0 || pubLen <= 0 || privData == nullptr || pubData == nullptr) {
        return Error{ErrorCode::InternalError, "failed to read serialized Ed25519 PEM"};
    }
    return Ed25519KeyPairPem{
        std::string(privData, static_cast<std::size_t>(privLen)),
        std::string(pubData, static_cast<std::size_t>(pubLen)),
    };
}

Result<PkeyPtr> loadEd25519PrivateKey(std::string_view pem, std::size_t maxBytes) {
    if (pem.empty() || pem.size() > maxBytes) {
        return Error{ErrorCode::InvalidArgument, "Ed25519 private key PEM is empty or oversized"};
    }
    BioPtr bio(BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size())));
    if (!bio) {
        return Error{ErrorCode::InternalError, "failed to allocate OpenSSL BIO for private key"};
    }
    PkeyPtr key(PEM_read_bio_PrivateKey(bio.get(), nullptr, rejectEncryptedPem, nullptr));
    if (!key) {
        ERR_clear_error();
        return Error{ErrorCode::InvalidArgument,
                     "failed to parse unencrypted Ed25519 private key PEM"};
    }
    if (EVP_PKEY_base_id(key.get()) != EVP_PKEY_ED25519) {
        return Error{ErrorCode::InvalidArgument, "signing key is not an Ed25519 key"};
    }
    return key;
}

Result<PkeyPtr> loadEd25519PublicKey(std::string_view pem, std::size_t maxBytes) {
    if (pem.empty() || pem.size() > maxBytes) {
        return Error{ErrorCode::InvalidArgument, "Ed25519 public key PEM is empty or oversized"};
    }
    BioPtr bio(BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size())));
    if (!bio) {
        return Error{ErrorCode::InternalError, "failed to allocate OpenSSL BIO for public key"};
    }
    PkeyPtr key(PEM_read_bio_PUBKEY(bio.get(), nullptr, nullptr, nullptr));
    if (!key || EVP_PKEY_base_id(key.get()) != EVP_PKEY_ED25519) {
        ERR_clear_error();
        return Error{ErrorCode::InvalidArgument, "failed to parse Ed25519 public key PEM"};
    }
    return key;
}

Result<std::string> exportEd25519PublicKeyPem(EVP_PKEY* key) {
    if (key == nullptr) {
        return Error{ErrorCode::InvalidArgument, "Ed25519 key is null"};
    }
    BioPtr bio(BIO_new(BIO_s_mem()));
    if (!bio || PEM_write_bio_PUBKEY(bio.get(), key) != 1) {
        return Error{ErrorCode::InternalError, "failed to export Ed25519 public key PEM"};
    }
    char* rawData = nullptr;
    const long len = BIO_get_mem_data(bio.get(), &rawData);
    if (rawData == nullptr || len <= 0) {
        return Error{ErrorCode::InternalError, "exported Ed25519 public key PEM is empty"};
    }
    return std::string(rawData, static_cast<std::size_t>(len));
}

std::optional<std::array<std::uint8_t, 32>> extractEd25519RawPublicKey(EVP_PKEY* key) {
    if (key == nullptr) {
        return std::nullopt;
    }
    std::array<std::uint8_t, 32> raw{};
    std::size_t rawLen = raw.size();
    if (EVP_PKEY_get_raw_public_key(key, raw.data(), &rawLen) != 1 || rawLen != raw.size()) {
        return std::nullopt;
    }
    return raw;
}

Result<std::string> signEd25519Hex(EVP_PKEY* privateKey, std::string_view payload) {
    if (privateKey == nullptr) {
        return Error{ErrorCode::InvalidArgument, "Ed25519 private key is null"};
    }
    MdCtxPtr ctx(EVP_MD_CTX_new());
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
    std::array<std::uint8_t, 64> sig{};
    if (EVP_DigestSign(ctx.get(), sig.data(), &sigLen,
                       reinterpret_cast<const unsigned char*>(payload.data()),
                       payload.size()) != 1 ||
        sigLen != 64) {
        return Error{ErrorCode::InternalError, "failed to sign Ed25519 payload"};
    }
    return hexEncode(sig);
}

Result<std::string> signEd25519Hex(std::string_view privateKeyPem, std::string_view payload) {
    auto key = loadEd25519PrivateKey(privateKeyPem);
    if (!key) {
        return Error{ErrorCode::InvalidState, "local Ed25519 private key is invalid"};
    }
    return signEd25519Hex(key.value().get(), payload);
}

bool verifyEd25519Hex(EVP_PKEY* publicKey, std::string_view payload, std::string_view sigHex) {
    if (publicKey == nullptr) {
        return false;
    }
    const auto sig = hexDecode(sigHex, /*allowUppercase=*/false);
    if (!sig || sig->size() != 64) {
        return false;
    }
    MdCtxPtr ctx(EVP_MD_CTX_new());
    return ctx && EVP_DigestVerifyInit(ctx.get(), nullptr, nullptr, nullptr, publicKey) == 1 &&
           EVP_DigestVerify(ctx.get(), sig->data(), sig->size(),
                            reinterpret_cast<const unsigned char*>(payload.data()),
                            payload.size()) == 1;
}

bool verifyEd25519Hex(std::string_view publicKeyPem, std::string_view payload,
                      std::string_view sigHex) {
    auto key = loadEd25519PublicKey(publicKeyPem);
    if (!key) {
        return false;
    }
    return verifyEd25519Hex(key.value().get(), payload, sigHex);
}

} // namespace yams::crypto
