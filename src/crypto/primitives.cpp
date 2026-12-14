// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/crypto/openssl_raii.h>

#include <algorithm>
#include <array>
#include <limits>

#include <openssl/crypto.h>
#include <openssl/err.h>
#include <openssl/rand.h>

namespace yams::crypto {

std::string opensslErrorString() {
    std::string out;
    std::array<char, 256> buf{};
    while (const unsigned long err = ERR_get_error()) {
        ERR_error_string_n(err, buf.data(), buf.size());
        if (!out.empty()) {
            out += "; ";
        }
        out += buf.data();
    }
    if (out.empty()) {
        return "unknown OpenSSL error";
    }
    return out;
}

Result<void> randomBytes(std::span<std::uint8_t> out) {
    if (out.empty()) {
        return {};
    }
    constexpr auto kMaxChunk = static_cast<std::size_t>(std::numeric_limits<int>::max());
    std::size_t offset = 0;
    while (offset < out.size()) {
        const std::size_t chunk = std::min(out.size() - offset, kMaxChunk);
        if (RAND_bytes(out.data() + offset, static_cast<int>(chunk)) != 1) {
            return Error{ErrorCode::InternalError, "RAND_bytes failed: " + opensslErrorString()};
        }
        offset += chunk;
    }
    return {};
}

bool constantTimeEqual(std::string_view a, std::string_view b) noexcept {
    if (a.size() != b.size()) {
        return false;
    }
    if (a.empty()) {
        return true;
    }
    return CRYPTO_memcmp(a.data(), b.data(), a.size()) == 0;
}

bool constantTimeEqual(std::span<const std::uint8_t> a, std::span<const std::uint8_t> b) noexcept {
    if (a.size() != b.size()) {
        return false;
    }
    if (a.empty()) {
        return true;
    }
    return CRYPTO_memcmp(a.data(), b.data(), a.size()) == 0;
}

} // namespace yams::crypto
