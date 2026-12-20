// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <yams/core/types.h>
#include <yams/crypto/openssl_raii.h>

namespace yams::crypto {

inline constexpr std::size_t kDefaultMaxEd25519PemBytes = std::size_t{64} * 1024;

struct Ed25519KeyPairPem {
    std::string privateKeyPem;
    std::string publicKeyPem;
};

/// Generate a fresh Ed25519 key pair encoded as unencrypted PKCS#8 private PEM and SPKI public PEM.
[[nodiscard]] Result<Ed25519KeyPairPem> generateEd25519KeyPairPem();

/// Parse an unencrypted Ed25519 private key PEM (rejects encrypted PEMs without prompting).
[[nodiscard]] Result<PkeyPtr>
loadEd25519PrivateKey(std::string_view pem, std::size_t maxBytes = kDefaultMaxEd25519PemBytes);

/// Parse an Ed25519 SPKI public key PEM.
[[nodiscard]] Result<PkeyPtr>
loadEd25519PublicKey(std::string_view pem, std::size_t maxBytes = kDefaultMaxEd25519PemBytes);

/// Export the SPKI public key PEM from an Ed25519 EVP_PKEY (private or public).
[[nodiscard]] Result<std::string> exportEd25519PublicKeyPem(EVP_PKEY* key);

/// Extract the 32-byte raw Ed25519 public key bytes from an EVP_PKEY.
[[nodiscard]] std::optional<std::array<std::uint8_t, 32>> extractEd25519RawPublicKey(EVP_PKEY* key);

/// Sign `payload` with an Ed25519 private key and return the 128-char lowercase hex signature.
[[nodiscard]] Result<std::string> signEd25519Hex(EVP_PKEY* privateKey, std::string_view payload);

/// Convenience overload accepting an unencrypted Ed25519 private key PEM.
[[nodiscard]] Result<std::string> signEd25519Hex(std::string_view privateKeyPem,
                                                 std::string_view payload);

/// Verify a 128-char lowercase hex Ed25519 signature over `payload`.
[[nodiscard]] bool verifyEd25519Hex(EVP_PKEY* publicKey, std::string_view payload,
                                    std::string_view sigHex);

/// Convenience overload accepting an Ed25519 public key PEM.
[[nodiscard]] bool verifyEd25519Hex(std::string_view publicKeyPem, std::string_view payload,
                                    std::string_view sigHex);

} // namespace yams::crypto
