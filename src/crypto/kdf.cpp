// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/crypto/kdf.h>
#include <yams/crypto/openssl_raii.h>

#include <limits>

#include <openssl/core_names.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/kdf.h>
#include <openssl/params.h>

namespace yams::crypto {
namespace {

constexpr std::size_t kSha256DigestLen = 32;
constexpr std::size_t kMaxHkdfSha256Len = 255 * kSha256DigestLen;

const unsigned char* nonNullData(std::span<const std::uint8_t> span) noexcept {
    static constexpr unsigned char kEmpty = 0;
    return span.empty() ? &kEmpty : reinterpret_cast<const unsigned char*>(span.data());
}

} // namespace

Result<std::array<std::uint8_t, 32>> sha256Raw(std::span<const std::uint8_t> data) {
    std::array<std::uint8_t, 32> digest{};
    unsigned int outLen = 0;
    if (EVP_Digest(nonNullData(data), data.size(), digest.data(), &outLen, EVP_sha256(), nullptr) !=
            1 ||
        outLen != digest.size()) {
        return Error{ErrorCode::InternalError,
                     "EVP_Digest(SHA256) failed: " + opensslErrorString()};
    }
    return digest;
}

Result<std::array<std::uint8_t, 32>> sha256Raw(std::string_view data) {
    return sha256Raw(std::span<const std::uint8_t>(
        reinterpret_cast<const std::uint8_t*>(data.data()), data.size()));
}

Result<std::array<std::uint8_t, 32>> hmacSha256(std::span<const std::uint8_t> key,
                                                std::span<const std::uint8_t> data) {
    if (key.size() > static_cast<std::size_t>(std::numeric_limits<int>::max())) {
        return Error{ErrorCode::InvalidArgument, "HMAC key exceeds maximum length"};
    }
    std::array<std::uint8_t, 32> tag{};
    unsigned int outLen = 0;
    if (HMAC(EVP_sha256(), nonNullData(key), static_cast<int>(key.size()), nonNullData(data),
             data.size(), tag.data(), &outLen) == nullptr ||
        outLen != tag.size()) {
        return Error{ErrorCode::InternalError, "HMAC(SHA256) failed: " + opensslErrorString()};
    }
    return tag;
}

Result<std::vector<std::uint8_t>> hkdfSha256(std::span<const std::uint8_t> ikm,
                                             std::span<const std::uint8_t> salt,
                                             std::span<const std::uint8_t> info,
                                             std::size_t outLen) {
    if (outLen == 0 || outLen > kMaxHkdfSha256Len) {
        return Error{ErrorCode::InvalidArgument,
                     "HKDF-SHA256 output length must be in range [1, 8160]"};
    }

    KdfPtr kdf(EVP_KDF_fetch(nullptr, "HKDF", nullptr));
    if (!kdf) {
        return Error{ErrorCode::InternalError,
                     "EVP_KDF_fetch(HKDF) failed: " + opensslErrorString()};
    }
    KdfCtxPtr ctx(EVP_KDF_CTX_new(kdf.get()));
    if (!ctx) {
        return Error{ErrorCode::InternalError,
                     "EVP_KDF_CTX_new(HKDF) failed: " + opensslErrorString()};
    }

    char digestName[] = "SHA256";
    std::array<OSSL_PARAM, 5> params = {
        OSSL_PARAM_construct_utf8_string(OSSL_KDF_PARAM_DIGEST, digestName, 0),
        OSSL_PARAM_construct_octet_string(OSSL_KDF_PARAM_KEY,
                                          const_cast<unsigned char*>(nonNullData(ikm)), ikm.size()),
        OSSL_PARAM_construct_octet_string(
            OSSL_KDF_PARAM_SALT, const_cast<unsigned char*>(nonNullData(salt)), salt.size()),
        OSSL_PARAM_construct_octet_string(
            OSSL_KDF_PARAM_INFO, const_cast<unsigned char*>(nonNullData(info)), info.size()),
        OSSL_PARAM_construct_end(),
    };

    std::vector<std::uint8_t> out(outLen);
    if (EVP_KDF_derive(ctx.get(), out.data(), out.size(), params.data()) != 1) {
        OPENSSL_cleanse(out.data(), out.size());
        return Error{ErrorCode::InternalError,
                     "EVP_KDF_derive(HKDF-SHA256) failed: " + opensslErrorString()};
    }
    return out;
}

} // namespace yams::crypto
