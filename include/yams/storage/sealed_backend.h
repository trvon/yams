// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <future>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include <yams/storage/storage_backend.h>

namespace yams::storage {

/// Cryptographic configuration for SealedBackend.
/// All keys are copied internally and cleansed with OPENSSL_cleanse on destruction.
struct SealedBackendConfig {
    /// 512-bit AES-256-SIV key (256-bit S2V + 256-bit CTR) also used for HMAC compaction.
    std::array<std::uint8_t, 64> nameKey{};
    /// Random 128-bit mailbox prefix (encoded as 22-char URL-safe Base64 + '/').
    std::array<std::uint8_t, 16> mailboxId{};
    /// Initial 256-bit chain key for the forward-secure HKDF-SHA256 ratchet.
    std::array<std::uint8_t, 32> initialChainKey{};
    /// Monotonic key epoch stamped into every sealed object header.
    std::uint32_t keyEpoch{1};
};

/// Zero-knowledge decorator implementing IStorageBackend over an untrusted inner store.
///
/// Key sealing:
///   - Splits logical keys on '/' and seals each segment deterministically with AES-256-SIV
///     (RFC 5297) using AAD = be32(depth) to prevent cross-depth segment swapping.
///   - Encodes each sealed segment in unpadded URL-safe Base64 (1.33x expansion).
///   - Deterministically MAC-compacts segments > 256 bytes as
///     "~" + base64url(HMAC-SHA256(nameKey, be32(depth) || segment)) so worst-case
///     1,024-byte logical keys remain strictly <= 1,024 bytes (S3 object key limit).
///   - Prepends a 22-char Base64url 128-bit mailbox prefix ("<mbox_id>/").
///
/// Value sealing:
///   - Forward-secure HKDF-SHA256 chain ratchet: CK_i -> (MK_i, CK_{i+1}), cleansing CK_i.
///   - Padmé padding (<=12% overhead, 1 KiB floor for "index/" keys).
///   - ChaCha20-Poly1305 AEAD with 25-byte header
///     [version:1][key_epoch:4][ratchet_step:4][nonce:12][plaintext_len:4]
///     and AAD = sealed_name || header.
class SealedBackend final : public IStorageBackend {
public:
    static constexpr std::uint8_t kFormatVersion = 1;
    static constexpr std::size_t kHeaderSize = 1 + 4 + 4 + 12 + 4; // 25 bytes
    static constexpr std::size_t kIndexFloorBytes = 1024;
    static constexpr std::size_t kMaxInlineSegmentBytes = 256;
    static constexpr std::size_t kMaxSealedKeyBytes = 1024;

    SealedBackend(std::shared_ptr<IStorageBackend> inner, const SealedBackendConfig& config);
    ~SealedBackend() override;

    SealedBackend(const SealedBackend&) = delete;
    SealedBackend& operator=(const SealedBackend&) = delete;

    // IStorageBackend interface
    Result<void> initialize(const BackendConfig& config) override;
    Result<void> store(std::string_view key, std::span<const std::byte> data) override;
    Result<std::vector<std::byte>> retrieve(std::string_view key) const override;
    Result<bool> exists(std::string_view key) const override;
    Result<void> remove(std::string_view key) override;
    Result<std::vector<std::string>> list(std::string_view prefix = "") const override;
    Result<ObjectListPage> listPage(std::string_view prefix, std::optional<std::string_view> cursor,
                                    std::size_t limit) const override;
    Result<::yams::StorageStats> getStats() const override;

    std::future<Result<void>> storeAsync(std::string_view key,
                                         std::span<const std::byte> data) override;
    std::future<Result<std::vector<std::byte>>> retrieveAsync(std::string_view key) const override;

    std::string getType() const override;
    bool isRemote() const override;
    Result<void> flush() override;
    Result<void> clear() override;
    void requestCancel() noexcept override;
    void resetCancel() noexcept override;

    // Key/value sealing & ratchet management helpers
    Result<std::string> sealKey(std::string_view key, bool preserveTrailingSlash = false) const;
    Result<std::string> unsealKey(std::string_view sealedKey) const;

    /// Explicitly retire and zeroize cached read message keys for steps < minStep.
    /// Any subsequent attempt to decrypt an object from a retired step will fail.
    void retireReadRatchetBelow(std::uint32_t minStep);

    [[nodiscard]] std::uint32_t writeRatchetStep() const noexcept;
    [[nodiscard]] std::uint32_t readRatchetStep() const noexcept;
    [[nodiscard]] std::string mailboxPrefix() const;

    /// Compute Padmé padded length with optional floor (<=12% overhead above floor).
    [[nodiscard]] static std::size_t padmeLength(std::size_t len,
                                                 std::size_t floorBytes = 0) noexcept;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace yams::storage
