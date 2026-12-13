// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <vector>

#include <yams/core/types.h>

namespace yams::crypto {

/// Compute a raw 32-byte SHA-256 digest via OpenSSL EVP.
[[nodiscard]] Result<std::array<std::uint8_t, 32>> sha256Raw(std::span<const std::uint8_t> data);

/// Compute a raw 32-byte SHA-256 digest over a string_view.
[[nodiscard]] Result<std::array<std::uint8_t, 32>> sha256Raw(std::string_view data);

/// Compute a 32-byte HMAC-SHA256 tag.
[[nodiscard]] Result<std::array<std::uint8_t, 32>> hmacSha256(std::span<const std::uint8_t> key,
                                                              std::span<const std::uint8_t> data);

/// Derive `outLen` bytes using RFC 5869 HKDF-SHA256 via OpenSSL EVP_KDF.
[[nodiscard]] Result<std::vector<std::uint8_t>> hkdfSha256(std::span<const std::uint8_t> ikm,
                                                           std::span<const std::uint8_t> salt,
                                                           std::span<const std::uint8_t> info,
                                                           std::size_t outLen);

} // namespace yams::crypto
