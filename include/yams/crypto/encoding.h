// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace yams::crypto {

/// Encode raw bytes as lowercase hexadecimal.
[[nodiscard]] std::string hexEncode(std::span<const std::uint8_t> bytes);

/// Decode hexadecimal text to raw bytes. Returns std::nullopt on odd length or invalid digits.
[[nodiscard]] std::optional<std::vector<std::uint8_t>> hexDecode(std::string_view hex,
                                                                 bool allowUppercase = true);

/// Encode raw bytes using standard padded RFC 4648 §4 base64.
[[nodiscard]] std::string base64Encode(std::span<const std::byte> bytes);
[[nodiscard]] std::string base64Encode(std::span<const std::uint8_t> bytes);

/// Decode standard padded RFC 4648 §4 base64 (ignoring ASCII whitespace).
/// Returns std::nullopt on invalid length, invalid characters, or malformed padding.
[[nodiscard]] std::optional<std::vector<std::byte>> base64Decode(std::string_view encoded);

/// Encode raw bytes using unpadded RFC 4648 §5 base64url.
[[nodiscard]] std::string base64UrlEncode(std::span<const std::uint8_t> bytes);

/// Encode string bytes using unpadded RFC 4648 §5 base64url.
[[nodiscard]] std::string base64UrlEncode(std::string_view text);

/// Strictly decode unpadded RFC 4648 §5 base64url.
/// Rejects '=' padding, invalid characters, invalid lengths (len % 4 == 1), and non-zero
/// trailing bits.
[[nodiscard]] std::optional<std::vector<std::uint8_t>> base64UrlDecode(std::string_view encoded);

} // namespace yams::crypto
