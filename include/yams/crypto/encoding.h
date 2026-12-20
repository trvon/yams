// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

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

/// Encode raw bytes using unpadded RFC 4648 §5 base64url.
[[nodiscard]] std::string base64UrlEncode(std::span<const std::uint8_t> bytes);

/// Encode string bytes using unpadded RFC 4648 §5 base64url.
[[nodiscard]] std::string base64UrlEncode(std::string_view text);

/// Strictly decode unpadded RFC 4648 §5 base64url.
/// Rejects '=' padding, invalid characters, invalid lengths (len % 4 == 1), and non-zero
/// trailing bits.
[[nodiscard]] std::optional<std::vector<std::uint8_t>> base64UrlDecode(std::string_view encoded);

} // namespace yams::crypto
