// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/crypto/encoding.h>

#include <array>

namespace yams::crypto {
namespace {

constexpr char kHexDigits[] = "0123456789abcdef";
constexpr char kBase64UrlAlphabet[] =
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

constexpr int hexNibble(unsigned char ch, bool allowUppercase) noexcept {
    if (ch >= '0' && ch <= '9') {
        return ch - '0';
    }
    if (ch >= 'a' && ch <= 'f') {
        return ch - 'a' + 10;
    }
    if (allowUppercase && ch >= 'A' && ch <= 'F') {
        return ch - 'A' + 10;
    }
    return -1;
}

constexpr std::array<std::int8_t, 256> makeBase64UrlDecodeTable() noexcept {
    std::array<std::int8_t, 256> table{};
    for (auto& entry : table) {
        entry = -1;
    }
    for (std::uint8_t i = 0; i < 64; ++i) {
        table[static_cast<unsigned char>(kBase64UrlAlphabet[i])] = static_cast<std::int8_t>(i);
    }
    return table;
}

constexpr auto kBase64UrlDecodeTable = makeBase64UrlDecodeTable();

} // namespace

std::string hexEncode(std::span<const std::uint8_t> bytes) {
    std::string out;
    out.reserve(bytes.size() * 2);
    for (const std::uint8_t byte : bytes) {
        out.push_back(kHexDigits[byte >> 4]);
        out.push_back(kHexDigits[byte & 0x0Fu]);
    }
    return out;
}

std::optional<std::vector<std::uint8_t>> hexDecode(std::string_view hex, bool allowUppercase) {
    if ((hex.size() % 2) != 0) {
        return std::nullopt;
    }
    std::vector<std::uint8_t> out;
    out.reserve(hex.size() / 2);
    for (std::size_t i = 0; i < hex.size(); i += 2) {
        const int hi = hexNibble(static_cast<unsigned char>(hex[i]), allowUppercase);
        const int lo = hexNibble(static_cast<unsigned char>(hex[i + 1]), allowUppercase);
        if (hi < 0 || lo < 0) {
            return std::nullopt;
        }
        out.push_back(static_cast<std::uint8_t>((hi << 4) | lo));
    }
    return out;
}

std::string base64UrlEncode(std::span<const std::uint8_t> bytes) {
    if (bytes.empty()) {
        return {};
    }
    const std::size_t fullGroups = bytes.size() / 3;
    const std::size_t rem = bytes.size() % 3;
    std::string out;
    out.reserve(fullGroups * 4 + (rem == 0 ? 0 : rem + 1));

    for (std::size_t i = 0; i < fullGroups * 3; i += 3) {
        const std::uint32_t triple = (static_cast<std::uint32_t>(bytes[i]) << 16) |
                                     (static_cast<std::uint32_t>(bytes[i + 1]) << 8) |
                                     static_cast<std::uint32_t>(bytes[i + 2]);
        out.push_back(kBase64UrlAlphabet[(triple >> 18) & 0x3Fu]);
        out.push_back(kBase64UrlAlphabet[(triple >> 12) & 0x3Fu]);
        out.push_back(kBase64UrlAlphabet[(triple >> 6) & 0x3Fu]);
        out.push_back(kBase64UrlAlphabet[triple & 0x3Fu]);
    }

    const std::size_t tail = fullGroups * 3;
    if (rem == 1) {
        const std::uint32_t b0 = bytes[tail];
        out.push_back(kBase64UrlAlphabet[(b0 >> 2) & 0x3Fu]);
        out.push_back(kBase64UrlAlphabet[(b0 & 0x03u) << 4]);
    } else if (rem == 2) {
        const std::uint32_t b0 = bytes[tail];
        const std::uint32_t b1 = bytes[tail + 1];
        out.push_back(kBase64UrlAlphabet[(b0 >> 2) & 0x3Fu]);
        out.push_back(kBase64UrlAlphabet[((b0 & 0x03u) << 4) | ((b1 >> 4) & 0x0Fu)]);
        out.push_back(kBase64UrlAlphabet[(b1 & 0x0Fu) << 2]);
    }
    return out;
}

std::string base64UrlEncode(std::string_view text) {
    return base64UrlEncode(std::span<const std::uint8_t>(
        reinterpret_cast<const std::uint8_t*>(text.data()), text.size()));
}

std::optional<std::vector<std::uint8_t>> base64UrlDecode(std::string_view encoded) {
    if (encoded.empty()) {
        return std::vector<std::uint8_t>{};
    }
    const std::size_t rem = encoded.size() % 4;
    if (rem == 1) {
        return std::nullopt;
    }

    const std::size_t fullGroups = encoded.size() / 4;
    std::vector<std::uint8_t> out;
    out.reserve(fullGroups * 3 + (rem == 0 ? 0 : rem - 1));

    for (std::size_t i = 0; i < fullGroups * 4; i += 4) {
        const int v0 = kBase64UrlDecodeTable[static_cast<unsigned char>(encoded[i])];
        const int v1 = kBase64UrlDecodeTable[static_cast<unsigned char>(encoded[i + 1])];
        const int v2 = kBase64UrlDecodeTable[static_cast<unsigned char>(encoded[i + 2])];
        const int v3 = kBase64UrlDecodeTable[static_cast<unsigned char>(encoded[i + 3])];
        if ((v0 | v1 | v2 | v3) < 0) {
            return std::nullopt;
        }
        const std::uint32_t triple =
            (static_cast<std::uint32_t>(v0) << 18) | (static_cast<std::uint32_t>(v1) << 12) |
            (static_cast<std::uint32_t>(v2) << 6) | static_cast<std::uint32_t>(v3);
        out.push_back(static_cast<std::uint8_t>((triple >> 16) & 0xFFu));
        out.push_back(static_cast<std::uint8_t>((triple >> 8) & 0xFFu));
        out.push_back(static_cast<std::uint8_t>(triple & 0xFFu));
    }

    const std::size_t tail = fullGroups * 4;
    if (rem == 2) {
        const int v0 = kBase64UrlDecodeTable[static_cast<unsigned char>(encoded[tail])];
        const int v1 = kBase64UrlDecodeTable[static_cast<unsigned char>(encoded[tail + 1])];
        if ((v0 | v1) < 0) {
            return std::nullopt;
        }
        // Strict RFC 4648 §3.5: non-canonical trailing 4 bits must be zero.
        if ((v1 & 0x0F) != 0) {
            return std::nullopt;
        }
        out.push_back(static_cast<std::uint8_t>((v0 << 2) | (v1 >> 4)));
    } else if (rem == 3) {
        const int v0 = kBase64UrlDecodeTable[static_cast<unsigned char>(encoded[tail])];
        const int v1 = kBase64UrlDecodeTable[static_cast<unsigned char>(encoded[tail + 1])];
        const int v2 = kBase64UrlDecodeTable[static_cast<unsigned char>(encoded[tail + 2])];
        if ((v0 | v1 | v2) < 0) {
            return std::nullopt;
        }
        // Strict RFC 4648 §3.5: non-canonical trailing 2 bits must be zero.
        if ((v2 & 0x03) != 0) {
            return std::nullopt;
        }
        out.push_back(static_cast<std::uint8_t>((v0 << 2) | (v1 >> 4)));
        out.push_back(static_cast<std::uint8_t>(((v1 & 0x0F) << 4) | (v2 >> 2)));
    }
    return out;
}

} // namespace yams::crypto
