// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>

#include <openssl/bio.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/kdf.h>

#include <yams/core/types.h>

namespace yams::crypto {

struct PkeyDeleter {
    void operator()(EVP_PKEY* ptr) const noexcept { EVP_PKEY_free(ptr); }
};

struct PkeyCtxDeleter {
    void operator()(EVP_PKEY_CTX* ptr) const noexcept { EVP_PKEY_CTX_free(ptr); }
};

struct CipherCtxDeleter {
    void operator()(EVP_CIPHER_CTX* ptr) const noexcept { EVP_CIPHER_CTX_free(ptr); }
};

struct MdCtxDeleter {
    void operator()(EVP_MD_CTX* ptr) const noexcept { EVP_MD_CTX_free(ptr); }
};

struct KdfDeleter {
    void operator()(EVP_KDF* ptr) const noexcept { EVP_KDF_free(ptr); }
};

struct KdfCtxDeleter {
    void operator()(EVP_KDF_CTX* ptr) const noexcept { EVP_KDF_CTX_free(ptr); }
};

struct BioDeleter {
    void operator()(BIO* ptr) const noexcept { BIO_free(ptr); }
};

using PkeyPtr = std::unique_ptr<EVP_PKEY, PkeyDeleter>;
using PkeyCtxPtr = std::unique_ptr<EVP_PKEY_CTX, PkeyCtxDeleter>;
using CipherCtxPtr = std::unique_ptr<EVP_CIPHER_CTX, CipherCtxDeleter>;
using MdCtxPtr = std::unique_ptr<EVP_MD_CTX, MdCtxDeleter>;
using KdfPtr = std::unique_ptr<EVP_KDF, KdfDeleter>;
using KdfCtxPtr = std::unique_ptr<EVP_KDF_CTX, KdfCtxDeleter>;
using BioPtr = std::unique_ptr<BIO, BioDeleter>;

/// RAII guard that wipes sensitive memory with `OPENSSL_cleanse` on scope exit.
class ScopedCleanse {
public:
    explicit ScopedCleanse(std::span<std::uint8_t> bytes) noexcept
        : data_(bytes.data()), size_(bytes.size()) {}

    explicit ScopedCleanse(std::span<std::byte> bytes) noexcept
        : data_(bytes.data()), size_(bytes.size()) {}

    explicit ScopedCleanse(std::string& str) noexcept : str_(&str) {}

    ScopedCleanse(const ScopedCleanse&) = delete;
    ScopedCleanse& operator=(const ScopedCleanse&) = delete;
    ScopedCleanse(ScopedCleanse&&) = delete;
    ScopedCleanse& operator=(ScopedCleanse&&) = delete;

    ~ScopedCleanse() noexcept {
        if (str_ != nullptr) {
            if (!str_->empty()) {
                OPENSSL_cleanse(str_->data(), str_->size());
            }
        } else if (data_ != nullptr && size_ > 0) {
            OPENSSL_cleanse(data_, size_);
        }
    }

private:
    void* data_{nullptr};
    std::size_t size_{0};
    std::string* str_{nullptr};
};

/// Drain the OpenSSL thread error queue into a human-readable string.
[[nodiscard]] std::string opensslErrorString();

/// Fill `out` with cryptographically secure random bytes via `RAND_bytes`.
/// Fails closed with `ErrorCode::InternalError` if OpenSSL does not return 1.
[[nodiscard]] Result<void> randomBytes(std::span<std::uint8_t> out);

/// Constant-time comparison using `CRYPTO_memcmp`. Returns false on length mismatch.
[[nodiscard]] bool constantTimeEqual(std::string_view a, std::string_view b) noexcept;

/// Constant-time byte-span comparison using `CRYPTO_memcmp`. Returns false on length mismatch.
[[nodiscard]] bool constantTimeEqual(std::span<const std::uint8_t> a,
                                     std::span<const std::uint8_t> b) noexcept;

} // namespace yams::crypto
