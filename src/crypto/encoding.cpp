// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/crypto/encoding.h>

#include <array>
#include <cctype>

namespace yams::crypto {
namespace {

constexpr std::array<char, 16> kHexDigits = {
    '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'a', 'b', 'c', 'd', 'e', 'f',
};

constexpr std::array<char, 64> makeAlphabet(std::string_view chars) noexcept {
    std::array<char, 64> out{};
    for (std::size_t i = 0; i < 64; ++i) {
        out[i] = chars[i];
    }
    return out;
}

constexpr auto kBase64StdAlphabet =
    makeAlphabet("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/");
constexpr auto kBase64UrlAlphabet =
    makeAlphabet("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_");

constexpr std::array<std::int8_t, 256> makeDecodeTable(const std::array<char, 64>& alphabet,
                                                       bool markPad) noexcept {
    std::array<std::int8_t, 256> table{};
    for (auto& entry : table) {
        entry = -1;
    }
    for (std::uint8_t i = 0; i < 64; ++i) {
        table[static_cast<unsigned char>(alphabet[i])] = static_cast<std::int8_t>(i);
    }
    if (markPad) {
        table[static_cast<unsigned char>('=')] = -2;
    }
    return table;
}

constexpr auto kBase64StdDecodeTable = makeDecodeTable(kBase64StdAlphabet, /*markPad=*/true);
constexpr auto kBase64UrlDecodeTable = makeDecodeTable(kBase64UrlAlphabet, /*markPad=*/false);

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

template <typename ByteT>
std::string encodeBase64Impl(std::span<const ByteT> bytes, const std::array<char, 64>& alphabet,
                             bool padded) {
    if (bytes.empty()) {
        return {};
    }
    const std::size_t fullGroups = bytes.size() / 3;
    const std::size_t rem = bytes.size() % 3;
    const std::size_t outLen = padded ? (fullGroups + (rem != 0 ? 1 : 0)) * 4
                                      : (fullGroups * 4 + (rem == 0 ? 0 : rem + 1));

    std::string out(outLen, '=');
    const std::span<char> dst(out);
    std::size_t o = 0;
    const std::size_t fullBytes = fullGroups * 3;
    for (std::size_t i = 0; i < fullBytes; i += 3) {
        const std::uint32_t triple = (static_cast<std::uint32_t>(bytes[i]) << 16) |
                                     (static_cast<std::uint32_t>(bytes[i + 1]) << 8) |
                                     static_cast<std::uint32_t>(bytes[i + 2]);
        dst[o] = alphabet[(triple >> 18) & 0x3Fu];
        dst[o + 1] = alphabet[(triple >> 12) & 0x3Fu];
        dst[o + 2] = alphabet[(triple >> 6) & 0x3Fu];
        dst[o + 3] = alphabet[triple & 0x3Fu];
        o += 4;
    }

    if (rem == 1) {
        const std::uint32_t b0 = static_cast<std::uint32_t>(bytes[fullBytes]);
        dst[o] = alphabet[(b0 >> 2) & 0x3Fu];
        dst[o + 1] = alphabet[(b0 & 0x03u) << 4];
    } else if (rem == 2) {
        const std::uint32_t b0 = static_cast<std::uint32_t>(bytes[fullBytes]);
        const std::uint32_t b1 = static_cast<std::uint32_t>(bytes[fullBytes + 1]);
        dst[o] = alphabet[(b0 >> 2) & 0x3Fu];
        dst[o + 1] = alphabet[((b0 & 0x03u) << 4) | ((b1 >> 4) & 0x0Fu)];
        dst[o + 2] = alphabet[(b1 & 0x0Fu) << 2];
    }
    return out;
}

std::optional<std::vector<std::byte>> decodeStandardBase64NoWhitespace(std::string_view input) {
    if (input.empty()) {
        return std::vector<std::byte>{};
    }
    if ((input.size() % 4) != 0) {
        return std::nullopt;
    }

    const std::size_t groups = input.size() / 4;
    std::size_t pad = 0;
    if (input[input.size() - 1] == '=') {
        ++pad;
        if (input[input.size() - 2] == '=') {
            ++pad;
        }
    }
    const std::size_t outLen = groups * 3 - pad;
    std::vector<std::byte> out(outLen);
    const std::span<std::byte> dst(out);
    const std::span<const char> src(input);

    std::size_t o = 0;
    const std::size_t fullGroupLimit = pad == 0 ? input.size() : input.size() - 4;
    for (std::size_t i = 0; i < fullGroupLimit; i += 4) {
        const int v0 = kBase64StdDecodeTable[static_cast<unsigned char>(src[i])];
        const int v1 = kBase64StdDecodeTable[static_cast<unsigned char>(src[i + 1])];
        const int v2 = kBase64StdDecodeTable[static_cast<unsigned char>(src[i + 2])];
        const int v3 = kBase64StdDecodeTable[static_cast<unsigned char>(src[i + 3])];
        if ((v0 | v1 | v2 | v3) < 0) {
            return std::nullopt;
        }
        const std::uint32_t triple =
            (static_cast<std::uint32_t>(v0) << 18) | (static_cast<std::uint32_t>(v1) << 12) |
            (static_cast<std::uint32_t>(v2) << 6) | static_cast<std::uint32_t>(v3);
        dst[o] = static_cast<std::byte>((triple >> 16) & 0xFFu);
        dst[o + 1] = static_cast<std::byte>((triple >> 8) & 0xFFu);
        dst[o + 2] = static_cast<std::byte>(triple & 0xFFu);
        o += 3;
    }

    if (pad != 0) {
        const std::size_t tail = fullGroupLimit;
        const int v0 = kBase64StdDecodeTable[static_cast<unsigned char>(src[tail])];
        const int v1 = kBase64StdDecodeTable[static_cast<unsigned char>(src[tail + 1])];
        const int v2 = kBase64StdDecodeTable[static_cast<unsigned char>(src[tail + 2])];
        const int v3 = kBase64StdDecodeTable[static_cast<unsigned char>(src[tail + 3])];
        if (v0 < 0 || v1 < 0) {
            return std::nullopt;
        }
        if (pad == 2) {
            if (v2 != -2 || v3 != -2) {
                return std::nullopt;
            }
            dst[o] = static_cast<std::byte>((v0 << 2) | (v1 >> 4));
        } else {
            if (v2 < 0 || v3 != -2) {
                return std::nullopt;
            }
            dst[o] = static_cast<std::byte>((v0 << 2) | (v1 >> 4));
            dst[o + 1] = static_cast<std::byte>(((v1 & 0x0F) << 4) | (v2 >> 2));
        }
    }
    return out;
}

} // namespace

std::string hexEncode(std::span<const std::uint8_t> bytes) {
    std::string out(bytes.size() * 2, '\0');
    const std::span<char> dst(out);
    for (std::size_t i = 0; i < bytes.size(); ++i) {
        const std::uint8_t byte = bytes[i];
        dst[i * 2] = kHexDigits[byte >> 4];
        dst[i * 2 + 1] = kHexDigits[byte & 0x0Fu];
    }
    return out;
}

std::optional<std::vector<std::uint8_t>> hexDecode(std::string_view hex, bool allowUppercase) {
    if ((hex.size() % 2) != 0) {
        return std::nullopt;
    }
    std::vector<std::uint8_t> out(hex.size() / 2);
    const std::span<std::uint8_t> dst(out);
    const std::span<const char> src(hex);
    for (std::size_t i = 0; i < dst.size(); ++i) {
        const int hi = hexNibble(static_cast<unsigned char>(src[i * 2]), allowUppercase);
        const int lo = hexNibble(static_cast<unsigned char>(src[i * 2 + 1]), allowUppercase);
        if (hi < 0 || lo < 0) {
            return std::nullopt;
        }
        dst[i] = static_cast<std::uint8_t>((hi << 4) | lo);
    }
    return out;
}

std::string base64Encode(std::span<const std::byte> bytes) {
    return encodeBase64Impl(bytes, kBase64StdAlphabet, /*padded=*/true);
}

std::string base64Encode(std::span<const std::uint8_t> bytes) {
    return encodeBase64Impl(bytes, kBase64StdAlphabet, /*padded=*/true);
}

std::optional<std::vector<std::byte>> base64Decode(std::string_view encoded) {
    if (encoded.empty()) {
        return std::vector<std::byte>{};
    }
    // Fast path: most encoded payloads (e.g. JSON envelopes) contain no whitespace.
    bool hasWhitespace = false;
    for (const char ch : encoded) {
        if (std::isspace(static_cast<unsigned char>(ch))) {
            hasWhitespace = true;
            break;
        }
    }
    if (!hasWhitespace) {
        return decodeStandardBase64NoWhitespace(encoded);
    }
    std::string clean;
    clean.reserve(encoded.size());
    for (const char ch : encoded) {
        if (!std::isspace(static_cast<unsigned char>(ch))) {
            clean.push_back(ch);
        }
    }
    return decodeStandardBase64NoWhitespace(clean);
}

std::string base64UrlEncode(std::span<const std::uint8_t> bytes) {
    return encodeBase64Impl(bytes, kBase64UrlAlphabet, /*padded=*/false);
}

std::string base64UrlEncode(std::string_view text) {
    return encodeBase64Impl(std::as_bytes(std::span<const char>(text)), kBase64UrlAlphabet,
                            /*padded=*/false);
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
    std::vector<std::uint8_t> out(fullGroups * 3 + (rem == 0 ? 0 : rem - 1));
    const std::span<std::uint8_t> dst(out);
    const std::span<const char> src(encoded);

    std::size_t o = 0;
    for (std::size_t i = 0; i < fullGroups * 4; i += 4) {
        const int v0 = kBase64UrlDecodeTable[static_cast<unsigned char>(src[i])];
        const int v1 = kBase64UrlDecodeTable[static_cast<unsigned char>(src[i + 1])];
        const int v2 = kBase64UrlDecodeTable[static_cast<unsigned char>(src[i + 2])];
        const int v3 = kBase64UrlDecodeTable[static_cast<unsigned char>(src[i + 3])];
        if ((v0 | v1 | v2 | v3) < 0) {
            return std::nullopt;
        }
        const std::uint32_t triple =
            (static_cast<std::uint32_t>(v0) << 18) | (static_cast<std::uint32_t>(v1) << 12) |
            (static_cast<std::uint32_t>(v2) << 6) | static_cast<std::uint32_t>(v3);
        dst[o] = static_cast<std::uint8_t>((triple >> 16) & 0xFFu);
        dst[o + 1] = static_cast<std::uint8_t>((triple >> 8) & 0xFFu);
        dst[o + 2] = static_cast<std::uint8_t>(triple & 0xFFu);
        o += 3;
    }

    const std::size_t tail = fullGroups * 4;
    if (rem == 2) {
        const int v0 = kBase64UrlDecodeTable[static_cast<unsigned char>(src[tail])];
        const int v1 = kBase64UrlDecodeTable[static_cast<unsigned char>(src[tail + 1])];
        if ((v0 | v1) < 0 || (v1 & 0x0F) != 0) {
            return std::nullopt;
        }
        dst[o] = static_cast<std::uint8_t>((v0 << 2) | (v1 >> 4));
    } else if (rem == 3) {
        const int v0 = kBase64UrlDecodeTable[static_cast<unsigned char>(src[tail])];
        const int v1 = kBase64UrlDecodeTable[static_cast<unsigned char>(src[tail + 1])];
        const int v2 = kBase64UrlDecodeTable[static_cast<unsigned char>(src[tail + 2])];
        if ((v0 | v1 | v2) < 0 || (v2 & 0x03) != 0) {
            return std::nullopt;
        }
        dst[o] = static_cast<std::uint8_t>((v0 << 2) | (v1 >> 4));
        dst[o + 1] = static_cast<std::uint8_t>(((v1 & 0x0F) << 4) | (v2 >> 2));
    }
    return out;
}

} // namespace yams::crypto
