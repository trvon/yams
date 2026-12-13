// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/memory_sync/pairing_uri.h>

#include <charconv>
#include <set>

#include <yams/common/string_utils.h>
#include <yams/memory_sync/memory_sync_config.h>

namespace yams::memory_sync {
namespace {

constexpr std::string_view kSchemePrefix = "yams://";

bool hasInvalidHostChars(std::string_view host, bool allowColon) noexcept {
    if (host.empty()) {
        return true;
    }
    for (const unsigned char ch : host) {
        if (ch <= 0x20 || ch >= 0x7F) {
            return true;
        }
        if (ch == '/' || ch == '?' || ch == '#' || ch == '@' || ch == '[' || ch == ']') {
            return true;
        }
        if (!allowColon && ch == ':') {
            return true;
        }
    }
    return false;
}

std::optional<std::uint16_t> parsePort(std::string_view text) noexcept {
    if (text.empty() || text.size() > 5) {
        return std::nullopt;
    }
    for (const char ch : text) {
        if (ch < '0' || ch > '9') {
            return std::nullopt;
        }
    }
    std::uint32_t value = 0;
    const auto [ptr, ec] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (ec != std::errc{} || ptr != text.data() + text.size() || value == 0 || value > 65535) {
        return std::nullopt;
    }
    return static_cast<std::uint16_t>(value);
}

std::optional<std::uint64_t> parsePositiveUint64(std::string_view text) noexcept {
    if (text.empty()) {
        return std::nullopt;
    }
    for (const char ch : text) {
        if (ch < '0' || ch > '9') {
            return std::nullopt;
        }
    }
    std::uint64_t value = 0;
    const auto [ptr, ec] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (ec != std::errc{} || ptr != text.data() + text.size() || value == 0) {
        return std::nullopt;
    }
    return value;
}

} // namespace

Result<std::string> formatPairingUri(const PairingUri& uri) {
    if (uri.host.empty()) {
        return Error{ErrorCode::InvalidArgument, "PairingUri host must not be empty"};
    }
    if (uri.port == 0) {
        return Error{ErrorCode::InvalidArgument, "PairingUri port must be non-zero"};
    }
    if (!isCanonicalCorpusId(uri.ring)) {
        return Error{ErrorCode::InvalidArgument, "PairingUri ring is not a canonical corpus ID"};
    }
    if (uri.epoch == 0) {
        return Error{ErrorCode::InvalidArgument, "PairingUri epoch must be positive"};
    }
    if (uri.nodeId.empty()) {
        return Error{ErrorCode::InvalidArgument, "PairingUri nodeId must not be empty"};
    }

    std::string_view rawHost = uri.host;
    bool isIpv6 = false;
    if (rawHost.size() >= 2 && rawHost.front() == '[' && rawHost.back() == ']') {
        rawHost = rawHost.substr(1, rawHost.size() - 2);
        isIpv6 = true;
    } else if (rawHost.find(':') != std::string_view::npos) {
        isIpv6 = true;
    }

    if (hasInvalidHostChars(rawHost, isIpv6)) {
        return Error{ErrorCode::InvalidArgument, "PairingUri host contains invalid characters"};
    }

    std::string out;
    out.reserve(128 + uri.host.size() + uri.ring.size() + uri.nodeId.size() + uri.token.size() +
                uri.mailboxUrl.size());
    out.append(kSchemePrefix);
    if (isIpv6) {
        out.push_back('[');
        out.append(rawHost);
        out.push_back(']');
    } else {
        out.append(rawHost);
    }
    out.push_back(':');
    out.append(std::to_string(uri.port));

    out.append("?ring=");
    out.append(yams::common::percentEncode(uri.ring));
    out.append("&epoch=");
    out.append(std::to_string(uri.epoch));
    out.append("&node=");
    out.append(yams::common::percentEncode(uri.nodeId));
    if (!uri.pin.empty()) {
        out.append("&pin=");
        out.append(yams::common::percentEncode(uri.pin));
    }
    if (!uri.writerPubKey.empty()) {
        out.append("&wk=");
        out.append(yams::common::percentEncode(uri.writerPubKey));
    }
    if (!uri.token.empty()) {
        out.append("&tok=");
        out.append(yams::common::percentEncode(uri.token));
    }
    out.append("&role=");
    out.append(syncRoleToString(uri.role));
    if (!uri.mailboxUrl.empty()) {
        out.append("&mbox=");
        out.append(yams::common::percentEncode(uri.mailboxUrl));
    }
    return out;
}

Result<PairingUri> parsePairingUri(std::string_view raw) {
    if (!raw.starts_with(kSchemePrefix)) {
        return Error{ErrorCode::InvalidArgument, "Pairing URI must start with yams://"};
    }
    for (const unsigned char ch : raw) {
        if (ch <= 0x20 || ch >= 0x7F || ch == '#') {
            return Error{ErrorCode::InvalidArgument,
                         "Pairing URI contains disallowed whitespace, control, or fragment char"};
        }
    }

    const std::string_view rest = raw.substr(kSchemePrefix.size());
    const std::size_t qpos = rest.find('?');
    if (qpos == std::string_view::npos) {
        return Error{ErrorCode::InvalidArgument, "Pairing URI missing query string"};
    }

    std::string_view authority = rest.substr(0, qpos);
    const std::string_view query = rest.substr(qpos + 1);
    if (authority.empty()) {
        return Error{ErrorCode::InvalidArgument, "Pairing URI missing host:port"};
    }
    if (authority.back() == '/') {
        authority.remove_suffix(1);
    }
    if (authority.find('/') != std::string_view::npos ||
        authority.find('@') != std::string_view::npos) {
        return Error{ErrorCode::InvalidArgument,
                     "Pairing URI authority must not contain userinfo or path"};
    }

    PairingUri parsed;
    std::string_view portText;
    if (authority.front() == '[') {
        const std::size_t closeBracket = authority.find(']');
        if (closeBracket == std::string_view::npos || closeBracket + 2 >= authority.size() ||
            authority[closeBracket + 1] != ':') {
            return Error{ErrorCode::InvalidArgument, "Invalid bracketed IPv6 host:port"};
        }
        const std::string_view ipv6Host = authority.substr(1, closeBracket - 1);
        if (hasInvalidHostChars(ipv6Host, true)) {
            return Error{ErrorCode::InvalidArgument, "Invalid IPv6 host in Pairing URI"};
        }
        parsed.host.assign(ipv6Host);
        portText = authority.substr(closeBracket + 2);
    } else {
        const std::size_t colon = authority.find(':');
        if (colon == std::string_view::npos ||
            authority.find(':', colon + 1) != std::string_view::npos) {
            return Error{ErrorCode::InvalidArgument, "Pairing URI requires host:port"};
        }
        const std::string_view host = authority.substr(0, colon);
        if (hasInvalidHostChars(host, false)) {
            return Error{ErrorCode::InvalidArgument, "Invalid host in Pairing URI"};
        }
        parsed.host.assign(host);
        portText = authority.substr(colon + 1);
    }

    const auto port = parsePort(portText);
    if (!port) {
        return Error{ErrorCode::InvalidArgument, "Invalid port in Pairing URI"};
    }
    parsed.port = *port;

    std::set<std::string_view> seenCanonicalKeys;
    auto markSeen = [&](std::string_view canonicalKey) -> Result<void> {
        if (!seenCanonicalKeys.insert(canonicalKey).second) {
            return Error{ErrorCode::InvalidArgument,
                         "Duplicate query parameter in Pairing URI: " + std::string(canonicalKey)};
        }
        return {};
    };

    std::size_t pos = 0;
    while (pos <= query.size()) {
        const std::size_t amp = query.find('&', pos);
        const std::string_view pair =
            (amp == std::string_view::npos) ? query.substr(pos) : query.substr(pos, amp - pos);
        if (!pair.empty()) {
            const std::size_t eq = pair.find('=');
            if (eq == std::string_view::npos || eq == 0) {
                return Error{ErrorCode::InvalidArgument, "Malformed query pair in Pairing URI"};
            }
            const std::string_view key = pair.substr(0, eq);
            const std::string_view rawVal = pair.substr(eq + 1);
            const auto decoded = yams::common::percentDecode(rawVal, false);
            if (!decoded) {
                return Error{ErrorCode::InvalidArgument,
                             "Invalid percent-encoding in Pairing URI parameter"};
            }

            if (key == "ring" || key == "corpus") {
                if (auto dup = markSeen("ring"); !dup) {
                    return dup.error();
                }
                parsed.ring = *decoded;
            } else if (key == "epoch") {
                if (auto dup = markSeen("epoch"); !dup) {
                    return dup.error();
                }
                const auto epoch = parsePositiveUint64(*decoded);
                if (!epoch) {
                    return Error{ErrorCode::InvalidArgument, "Invalid epoch in Pairing URI"};
                }
                parsed.epoch = *epoch;
            } else if (key == "node") {
                if (auto dup = markSeen("node"); !dup) {
                    return dup.error();
                }
                parsed.nodeId = *decoded;
            } else if (key == "pin") {
                if (auto dup = markSeen("pin"); !dup) {
                    return dup.error();
                }
                parsed.pin = *decoded;
            } else if (key == "wk") {
                if (auto dup = markSeen("wk"); !dup) {
                    return dup.error();
                }
                parsed.writerPubKey = *decoded;
            } else if (key == "tok" || key == "token") {
                if (auto dup = markSeen("tok"); !dup) {
                    return dup.error();
                }
                parsed.token = *decoded;
            } else if (key == "role") {
                if (auto dup = markSeen("role"); !dup) {
                    return dup.error();
                }
                const auto role = parseSyncRole(*decoded);
                if (!role) {
                    return Error{ErrorCode::InvalidArgument, "Invalid role in Pairing URI"};
                }
                parsed.role = *role;
            } else if (key == "mbox" || key == "mailbox") {
                if (auto dup = markSeen("mbox"); !dup) {
                    return dup.error();
                }
                parsed.mailboxUrl = *decoded;
            }
        }
        if (amp == std::string_view::npos) {
            break;
        }
        pos = amp + 1;
    }

    if (!isCanonicalCorpusId(parsed.ring)) {
        return Error{ErrorCode::InvalidArgument,
                     "Pairing URI ring is missing or not a canonical corpus ID"};
    }
    if (parsed.nodeId.empty()) {
        return Error{ErrorCode::InvalidArgument, "Pairing URI missing required node parameter"};
    }
    return parsed;
}

} // namespace yams::memory_sync
