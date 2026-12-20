// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#pragma once

#include <yams/core/types.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <span>
#include <vector>

namespace yams::crypto {

/// Wire and primitive sizes for Noise_PQKK_X25519+MLKEM768_ChaChaPoly_SHA256.
inline constexpr std::size_t kX25519PublicKeySize = 32;
inline constexpr std::size_t kX25519PrivateKeySize = 32;
inline constexpr std::size_t kMlKem768PublicKeySize = 1184;
inline constexpr std::size_t kMlKem768PrivateKeySize = 2400;
inline constexpr std::size_t kMlKem768CiphertextSize = 1088;
inline constexpr std::size_t kSharedSecretSize = 32;
inline constexpr std::size_t kAeadKeySize = 32;
inline constexpr std::size_t kAeadNonceSize = 12;
inline constexpr std::size_t kAeadTagSize = 16;
inline constexpr std::size_t kHandshakeHashSize = 32;

inline constexpr std::size_t kHybridPublicKeySize =
    kX25519PublicKeySize + kMlKem768PublicKeySize; // 1,216 B
inline constexpr std::size_t kHybridPrivateKeySize =
    kX25519PrivateKeySize + kMlKem768PrivateKeySize; // 2,432 B

/// PQKK msg1: e_x(32) || e_kem(1184) || ct_rs(1088) || tag(16) = 2,320 B.
inline constexpr std::size_t kPqkkMessage1Size =
    kX25519PublicKeySize + kMlKem768PublicKeySize + kMlKem768CiphertextSize + kAeadTagSize;

/// PQKK msg2: e_x(32) || ct_ie(1088) || ct_is(1088) || tag(16) = 2,224 B.
inline constexpr std::size_t kPqkkMessage2Size =
    kX25519PublicKeySize + kMlKem768CiphertextSize + kMlKem768CiphertextSize + kAeadTagSize;

/// Returns true if compiled against OpenSSL >= 3.5 with native ML-KEM-768 support.
[[nodiscard]] bool isPqNoiseSupported() noexcept;

/// 1,216-byte wire representation of a hybrid X25519 + ML-KEM-768 public key.
struct HybridPublicKey {
    std::array<std::uint8_t, kX25519PublicKeySize> x25519{};
    std::array<std::uint8_t, kMlKem768PublicKeySize> mlKem768{};

    [[nodiscard]] std::array<std::uint8_t, kHybridPublicKeySize> toBytes() const noexcept;
    [[nodiscard]] static Result<HybridPublicKey> fromBytes(std::span<const std::uint8_t> bytes);

    bool operator==(const HybridPublicKey& other) const noexcept = default;
};

/// Hybrid static keypair (X25519 + ML-KEM-768).
/// Move-only; all private key material is zeroized via OPENSSL_cleanse on destruction.
class HybridStaticKeyPair {
public:
    HybridStaticKeyPair() = default;
    ~HybridStaticKeyPair();

    HybridStaticKeyPair(const HybridStaticKeyPair&) = delete;
    HybridStaticKeyPair& operator=(const HybridStaticKeyPair&) = delete;
    HybridStaticKeyPair(HybridStaticKeyPair&& other) noexcept;
    HybridStaticKeyPair& operator=(HybridStaticKeyPair&& other) noexcept;

    /// Generates a fresh X25519 + ML-KEM-768 static keypair.
    [[nodiscard]] static Result<HybridStaticKeyPair> generate();

    /// Deserializes a hybrid keypair from raw private key bytes (x25519Priv(32) || mlKemPriv(2400))
    /// and derives the corresponding public keys.
    [[nodiscard]] static Result<HybridStaticKeyPair>
    fromPrivateBytes(std::span<const std::uint8_t> bytes);

    /// Serializes private key material: x25519Priv(32) || mlKemPriv(2400) = 2,432 B.
    /// Caller is responsible for cleansing the returned buffer after use.
    [[nodiscard]] std::vector<std::uint8_t> serializePrivate() const;

    [[nodiscard]] const HybridPublicKey& publicKey() const noexcept { return publicKey_; }
    [[nodiscard]] std::span<const std::uint8_t, kX25519PrivateKeySize>
    x25519Private() const noexcept {
        return x25519Private_;
    }
    [[nodiscard]] std::span<const std::uint8_t, kMlKem768PrivateKeySize>
    mlKem768Private() const noexcept {
        return mlKem768Private_;
    }
    [[nodiscard]] bool valid() const noexcept { return valid_; }

private:
    void cleanse() noexcept;

    HybridPublicKey publicKey_{};
    std::array<std::uint8_t, kX25519PrivateKeySize> x25519Private_{};
    std::array<std::uint8_t, kMlKem768PrivateKeySize> mlKem768Private_{};
    bool valid_{false};
};

/// Authenticated transport session derived from a completed PQKK handshake.
/// Uses ChaCha20-Poly1305 with monotonic 64-bit nonce counters and zeroizes keys on destruction.
class TransportState {
public:
    TransportState() = default;
    ~TransportState();

    TransportState(const TransportState&) = delete;
    TransportState& operator=(const TransportState&) = delete;
    TransportState(TransportState&& other) noexcept;
    TransportState& operator=(TransportState&& other) noexcept;

    /// Constructs a TransportState from explicit keys and optional initial nonces.
    [[nodiscard]] static TransportState
    fromKeys(const std::array<std::uint8_t, kAeadKeySize>& txKey,
             const std::array<std::uint8_t, kAeadKeySize>& rxKey,
             const std::array<std::uint8_t, kHandshakeHashSize>& handshakeHash,
             std::uint64_t initialTxNonce = 0, std::uint64_t initialRxNonce = 0) noexcept;

    /// Encrypts plaintext with ChaCha20-Poly1305 using the current txNonce and optional AAD.
    /// Returns ciphertext || 16-byte Poly1305 tag and increments txNonce.
    /// Fails with ErrorCode::ResourceExhausted on nonce overflow.
    [[nodiscard]] Result<std::vector<std::uint8_t>>
    encryptFrame(std::span<const std::uint8_t> plaintext, std::span<const std::uint8_t> aad = {});

    /// Decrypts ciphertext || 16-byte tag using the current rxNonce and optional AAD.
    /// Increments rxNonce only on successful authentication.
    /// Fails with ErrorCode::Unauthorized on tampering, replay, or wrong AAD,
    /// and ErrorCode::ResourceExhausted on nonce overflow.
    [[nodiscard]] Result<std::vector<std::uint8_t>>
    decryptFrame(std::span<const std::uint8_t> ciphertextWithTag,
                 std::span<const std::uint8_t> aad = {});

    [[nodiscard]] const std::array<std::uint8_t, kAeadKeySize>& txKey() const noexcept {
        return txKey_;
    }
    [[nodiscard]] const std::array<std::uint8_t, kAeadKeySize>& rxKey() const noexcept {
        return rxKey_;
    }
    [[nodiscard]] const std::array<std::uint8_t, kHandshakeHashSize>&
    handshakeHash() const noexcept {
        return handshakeHash_;
    }
    [[nodiscard]] std::uint64_t txNonce() const noexcept;
    [[nodiscard]] std::uint64_t rxNonce() const noexcept;
    [[nodiscard]] bool valid() const noexcept;

private:
    void cleanse() noexcept;
    void cleanseLocked() noexcept;

    mutable std::mutex txMutex_;
    mutable std::mutex rxMutex_;
    std::array<std::uint8_t, kAeadKeySize> txKey_{};
    std::array<std::uint8_t, kAeadKeySize> rxKey_{};
    std::array<std::uint8_t, kHandshakeHashSize> handshakeHash_{};
    std::uint64_t txNonce_{0};
    std::uint64_t rxNonce_{0};
    bool valid_{false};
};

using PqNoiseSession = TransportState;

/// Initiator side of the 1-RTT PQKK handshake.
/// Holds ephemeral handshake state between createMessage1() and processMessage2();
/// all ephemeral key material is zeroized upon completion or destruction.
class PqNoiseInitiator {
public:
    PqNoiseInitiator();
    ~PqNoiseInitiator();

    PqNoiseInitiator(const PqNoiseInitiator&) = delete;
    PqNoiseInitiator& operator=(const PqNoiseInitiator&) = delete;
    PqNoiseInitiator(PqNoiseInitiator&& other) noexcept;
    PqNoiseInitiator& operator=(PqNoiseInitiator&& other) noexcept;

    /// Generates ephemeral hybrid keys and produces 2,320-byte msg1:
    /// e_x(32) || e_kem(1184) || ct_rs(1088) || tag(16).
    [[nodiscard]] Result<std::vector<std::uint8_t>>
    createMessage1(const HybridStaticKeyPair& localStatic, const HybridPublicKey& remoteStaticPub);

    /// Verifies and decapsulates 2,224-byte msg2, zeroizes all ephemeral state,
    /// and derives the matching TransportState.
    [[nodiscard]] Result<TransportState> processMessage2(std::span<const std::uint8_t> msg2);

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

/// Output of PqNoiseResponder::processMessage1AndCreateMessage2.
struct ResponderHandshakeResult {
    std::vector<std::uint8_t> message2;
    TransportState transport;
};

/// Responder side of the 1-RTT PQKK handshake.
class PqNoiseResponder {
public:
    /// Verifies/decapsulates 2,320-byte msg1, encapsulates to initiator's ephemeral + static keys,
    /// produces 2,224-byte msg2 (e_x(32) || ct_ie(1088) || ct_is(1088) || tag(16)),
    /// and derives the TransportState.
    [[nodiscard]] static Result<ResponderHandshakeResult>
    processMessage1AndCreateMessage2(const HybridStaticKeyPair& localStatic,
                                     const HybridPublicKey& remoteStaticPub,
                                     std::span<const std::uint8_t> msg1);
};

} // namespace yams::crypto
