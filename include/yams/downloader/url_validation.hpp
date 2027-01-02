#pragma once

/*
 * YAMS Downloader - URL, HTTP Header, Content-Disposition, and Log Redaction Validation
 *
 * Pure, header-only C++20 security validators shared across downloader, daemon dispatcher,
 * and MCP handlers to enforce fail-closed URL/protocol/header/filename containment.
 */

#include <yams/core/types.h>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace yams::downloader {

struct ParsedDownloadUrl {
    std::string scheme;
    std::string host;
    std::uint16_t port = 0;
    std::string path;
};

namespace detail {

[[nodiscard]] constexpr bool isAsciiAlpha(unsigned char c) noexcept {
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
}

[[nodiscard]] constexpr bool isAsciiDigit(unsigned char c) noexcept {
    return c >= '0' && c <= '9';
}

[[nodiscard]] constexpr bool isAsciiHex(unsigned char c) noexcept {
    return isAsciiDigit(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
}

[[nodiscard]] constexpr char toAsciiLower(unsigned char c) noexcept {
    return (c >= 'A' && c <= 'Z') ? static_cast<char>(c + ('a' - 'A')) : static_cast<char>(c);
}

[[nodiscard]] inline std::string asciiLowerString(std::string_view sv) {
    std::string out;
    out.reserve(sv.size());
    for (char ch : sv) {
        out.push_back(toAsciiLower(static_cast<unsigned char>(ch)));
    }
    return out;
}

[[nodiscard]] constexpr std::string_view trimAsciiWhitespace(std::string_view sv) noexcept {
    while (!sv.empty()) {
        const auto c = static_cast<unsigned char>(sv.front());
        if (c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\v' || c == '\f') {
            sv.remove_prefix(1);
        } else {
            break;
        }
    }
    while (!sv.empty()) {
        const auto c = static_cast<unsigned char>(sv.back());
        if (c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\v' || c == '\f') {
            sv.remove_suffix(1);
        } else {
            break;
        }
    }
    return sv;
}

// RFC 9110 Section 5.6.2 tchar:
// "!" / "#" / "$" / "%" / "&" / "'" / "*" / "+" / "-" / "." /
// "^" / "_" / "`" / "|" / "~" / DIGIT / ALPHA
[[nodiscard]] constexpr bool isRfc9110Tchar(unsigned char c) noexcept {
    if (isAsciiAlpha(c) || isAsciiDigit(c)) {
        return true;
    }
    switch (c) {
        case '!':
        case '#':
        case '$':
        case '%':
        case '&':
        case '\'':
        case '*':
        case '+':
        case '-':
        case '.':
        case '^':
        case '_':
        case '`':
        case '|':
        case '~':
            return true;
        default:
            return false;
    }
}

[[nodiscard]] inline std::optional<std::uint16_t>
parsePortStrict(std::string_view portView) noexcept {
    if (portView.empty() || portView.size() > 5) {
        return std::nullopt;
    }
    std::uint32_t value = 0;
    for (char ch : portView) {
        const auto uc = static_cast<unsigned char>(ch);
        if (!isAsciiDigit(uc)) {
            return std::nullopt;
        }
        value = (value * 10u) + static_cast<std::uint32_t>(uc - '0');
        if (value > 65535u) {
            return std::nullopt;
        }
    }
    if (value == 0u) {
        return std::nullopt;
    }
    return static_cast<std::uint16_t>(value);
}

[[nodiscard]] constexpr int hexDigitValue(unsigned char c) noexcept {
    if (c >= '0' && c <= '9') {
        return static_cast<int>(c - '0');
    }
    if (c >= 'a' && c <= 'f') {
        return 10 + static_cast<int>(c - 'a');
    }
    if (c >= 'A' && c <= 'F') {
        return 10 + static_cast<int>(c - 'A');
    }
    return -1;
}

[[nodiscard]] inline std::string percentDecode(std::string_view sv) {
    std::string out;
    out.reserve(sv.size());
    for (std::size_t i = 0; i < sv.size(); ++i) {
        if (sv[i] == '%' && i + 2 < sv.size()) {
            const int hi = hexDigitValue(static_cast<unsigned char>(sv[i + 1]));
            const int lo = hexDigitValue(static_cast<unsigned char>(sv[i + 2]));
            if (hi >= 0 && lo >= 0) {
                out.push_back(static_cast<char>((hi << 4) | lo));
                i += 2;
                continue;
            }
        }
        out.push_back(sv[i]);
    }
    return out;
}

[[nodiscard]] inline bool isValidIpv6Literal(std::string_view host) noexcept {
    if (host.empty()) {
        return false;
    }
    bool sawColon = false;
    bool sawHex = false;
    int consecutiveColons = 0;
    for (char ch : host) {
        const auto uc = static_cast<unsigned char>(ch);
        if (uc == ':') {
            sawColon = true;
            ++consecutiveColons;
            if (consecutiveColons >= 3) {
                return false;
            }
        } else if (isAsciiHex(uc)) {
            sawHex = true;
            consecutiveColons = 0;
        } else if (uc == '.') {
            consecutiveColons = 0;
        } else {
            // Rejects zone IDs ('%'), brackets, whitespace, backslashes, etc.
            return false;
        }
    }
    if (!sawColon) {
        return false;
    }
    return sawHex || host == "::";
}

[[nodiscard]] inline bool isValidRegNameHost(std::string_view host) noexcept {
    if (host.empty() || host.front() == '.') {
        return false;
    }
    bool prevDot = false;
    for (char ch : host) {
        const auto uc = static_cast<unsigned char>(ch);
        if (isAsciiAlpha(uc) || isAsciiDigit(uc) || uc == '-') {
            prevDot = false;
        } else if (uc == '.') {
            if (prevDot) {
                return false;
            }
            prevDot = true;
        } else {
            return false;
        }
    }
    return host != ".";
}

} // namespace detail

/**
 * Parse and strictly validate a download URL.
 *
 * Enforces:
 * - Non-empty URL with no ASCII control characters (<= 0x1F, 0x7F), NUL, or whitespace.
 * - Strictly `http` or `https` scheme (case-insensitive ASCII, normalized lowercase).
 * - No backslashes (`\`) or userinfo (`@`) in scheme/authority.
 * - Non-empty host; IPv6 literals `[...]` validated (no zone IDs `%`); optional `:port`
 * in 1..65535.
 */
[[nodiscard]] inline Result<ParsedDownloadUrl> parseAndValidateDownloadUrl(std::string_view url) {
    if (url.empty()) {
        return yams::Error{yams::ErrorCode::InvalidArgument, "Download URL must not be empty"};
    }

    for (char ch : url) {
        const auto uc = static_cast<unsigned char>(ch);
        // Reject NUL, control characters (<= 0x1F, 0x7F), and ASCII space (0x20).
        if (uc <= 0x20u || uc == 0x7Fu) {
            return yams::Error{yams::ErrorCode::InvalidArgument,
                               "Download URL contains control characters or whitespace"};
        }
    }

    const auto schemePos = url.find("://");
    if (schemePos == std::string_view::npos || schemePos == 0) {
        return yams::Error{yams::ErrorCode::InvalidArgument,
                           "Download URL is missing a valid scheme"};
    }

    const std::string scheme = detail::asciiLowerString(url.substr(0, schemePos));
    if (scheme != "http" && scheme != "https") {
        return yams::Error{yams::ErrorCode::PermissionDenied,
                           "Unsupported download URL scheme (only http and https are allowed)"};
    }

    const std::string_view rest = url.substr(schemePos + 3);
    if (rest.empty()) {
        return yams::Error{yams::ErrorCode::InvalidArgument,
                           "Download URL is missing an authority/host"};
    }

    const auto pathPos = rest.find_first_of("/?#");
    const std::string_view authority =
        (pathPos == std::string_view::npos) ? rest : rest.substr(0, pathPos);
    const std::string_view pathView =
        (pathPos == std::string_view::npos) ? std::string_view{} : rest.substr(pathPos);

    if (authority.empty()) {
        return yams::Error{yams::ErrorCode::InvalidArgument,
                           "Download URL is missing an authority/host"};
    }

    if (authority.find('\\') != std::string_view::npos) {
        return yams::Error{yams::ErrorCode::InvalidArgument,
                           "Download URL authority must not contain backslashes"};
    }

    if (authority.find('@') != std::string_view::npos) {
        return yams::Error{yams::ErrorCode::InvalidArgument,
                           "Download URL authority must not contain userinfo (@)"};
    }

    std::string host;
    std::uint16_t port = 0;

    if (authority.front() == '[') {
        const auto closePos = authority.find(']');
        if (closePos == std::string_view::npos || closePos <= 1) {
            return yams::Error{yams::ErrorCode::InvalidArgument,
                               "Download URL contains malformed IPv6 host brackets"};
        }
        const std::string_view ipv6View = authority.substr(1, closePos - 1);
        if (!detail::isValidIpv6Literal(ipv6View)) {
            return yams::Error{yams::ErrorCode::InvalidArgument,
                               "Download URL contains invalid IPv6 host literal"};
        }
        const std::string_view trailing = authority.substr(closePos + 1);
        if (!trailing.empty()) {
            if (trailing.front() != ':') {
                return yams::Error{yams::ErrorCode::InvalidArgument,
                                   "Download URL contains unexpected characters after IPv6 host"};
            }
            const auto parsedPort = detail::parsePortStrict(trailing.substr(1));
            if (!parsedPort) {
                return yams::Error{yams::ErrorCode::InvalidArgument,
                                   "Download URL contains invalid port"};
            }
            port = *parsedPort;
        }
        host = detail::asciiLowerString(ipv6View);
    } else {
        if (authority.find('[') != std::string_view::npos ||
            authority.find(']') != std::string_view::npos) {
            return yams::Error{yams::ErrorCode::InvalidArgument,
                               "Download URL contains stray brackets in host"};
        }
        const auto colonPos = authority.find(':');
        std::string_view hostView = authority;
        if (colonPos != std::string_view::npos) {
            if (authority.find(':', colonPos + 1) != std::string_view::npos) {
                return yams::Error{yams::ErrorCode::InvalidArgument,
                                   "Download URL contains multiple colons in non-IPv6 authority"};
            }
            hostView = authority.substr(0, colonPos);
            const auto parsedPort = detail::parsePortStrict(authority.substr(colonPos + 1));
            if (!parsedPort) {
                return yams::Error{yams::ErrorCode::InvalidArgument,
                                   "Download URL contains invalid port"};
            }
            port = *parsedPort;
        }
        if (!detail::isValidRegNameHost(hostView)) {
            return yams::Error{yams::ErrorCode::InvalidArgument,
                               "Download URL contains invalid host"};
        }
        host = detail::asciiLowerString(hostView);
    }

    ParsedDownloadUrl parsed;
    parsed.scheme = scheme;
    parsed.host = std::move(host);
    parsed.port = port;
    parsed.path = std::string(pathView);
    return parsed;
}

/**
 * Validate an outbound HTTP header name and value against CRLF/NUL injection.
 *
 * Enforces RFC 9110 `tchar` for non-empty `name` and rejects `\r`, `\n`, `\0`, and
 * control characters (except horizontal tab `\t`) in `value`.
 */
[[nodiscard]] inline Result<void> validateHttpHeader(std::string_view name,
                                                     std::string_view value) {
    if (name.empty()) {
        return yams::Error{yams::ErrorCode::InvalidArgument, "HTTP header name must not be empty"};
    }
    for (char ch : name) {
        if (!detail::isRfc9110Tchar(static_cast<unsigned char>(ch))) {
            return yams::Error{yams::ErrorCode::InvalidArgument,
                               "HTTP header name contains invalid token character"};
        }
    }
    for (char ch : value) {
        const auto uc = static_cast<unsigned char>(ch);
        if (uc == '\r' || uc == '\n' || uc == '\0' || (uc < 0x20u && uc != '\t') || uc == 0x7Fu) {
            return yams::Error{yams::ErrorCode::InvalidArgument,
                               "HTTP header value contains forbidden control or CRLF character"};
        }
    }
    return Result<void>{};
}

/**
 * Sanitize a server-suggested filename (e.g. from Content-Disposition).
 *
 * Extracts the basename after the last `/` or `\`, strips control characters (< 0x20, 0x7F),
 * trims surrounding ASCII whitespace, rejects empty/`.`, `..`, and caps length at 255 bytes.
 */
[[nodiscard]] inline std::string sanitizeSuggestedFilename(std::string_view raw) {
    // Strip path separators and Windows drive-letter prefix (e.g. "C:foo", "C:..").
    const auto sep = raw.find_last_of("/\\:");
    const std::string_view base = (sep == std::string_view::npos) ? raw : raw.substr(sep + 1);

    std::string cleaned;
    cleaned.reserve(base.size() < 255 ? base.size() : 255);
    for (char ch : base) {
        const auto uc = static_cast<unsigned char>(ch);
        if (uc < 0x20u || uc == 0x7Fu) {
            continue;
        }
        cleaned.push_back(ch);
    }

    auto trimTrailingDotsAndSpace = [](std::string_view sv) noexcept {
        sv = detail::trimAsciiWhitespace(sv);
        while (!sv.empty()) {
            const auto c = static_cast<unsigned char>(sv.back());
            if (c == '.' || c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\v' ||
                c == '\f') {
                sv.remove_suffix(1);
            } else {
                break;
            }
        }
        return sv;
    };

    std::string out(trimTrailingDotsAndSpace(cleaned));
    if (out.size() > 255) {
        out.resize(255);
        out = std::string(trimTrailingDotsAndSpace(out));
    }

    if (out.empty() || out == "." || out == "..") {
        return {};
    }
    return out;
}

/**
 * Parse and sanitize `filename*` / `filename` from a Content-Disposition header value.
 * Prefers `filename*` (RFC 5987, percent-decoded before sanitization) over `filename`
 * when both are valid.
 */
[[nodiscard]] inline std::optional<std::string>
parseContentDispositionFilename(std::string_view headerValue) {
    std::optional<std::string> plainFilename;
    std::optional<std::string> extFilename;

    std::size_t pos = 0;
    while (pos < headerValue.size()) {
        const std::size_t semi = headerValue.find(';', pos);
        const std::size_t len =
            (semi == std::string_view::npos) ? (headerValue.size() - pos) : (semi - pos);
        const std::string_view part = detail::trimAsciiWhitespace(headerValue.substr(pos, len));
        if (!part.empty()) {
            const auto eq = part.find('=');
            if (eq != std::string_view::npos) {
                const std::string pkey =
                    detail::asciiLowerString(detail::trimAsciiWhitespace(part.substr(0, eq)));
                std::string_view pval = detail::trimAsciiWhitespace(part.substr(eq + 1));
                if (pval.size() >= 2 && ((pval.front() == '"' && pval.back() == '"') ||
                                         (pval.front() == '\'' && pval.back() == '\''))) {
                    pval = pval.substr(1, pval.size() - 2);
                }
                if (pkey == "filename*") {
                    const auto apos = pval.find("''");
                    const std::string_view candidate =
                        (apos != std::string_view::npos) ? pval.substr(apos + 2) : pval;
                    const std::string decoded = detail::percentDecode(candidate);
                    auto sanitized = sanitizeSuggestedFilename(decoded);
                    if (!sanitized.empty()) {
                        extFilename = std::move(sanitized);
                    }
                } else if (pkey == "filename") {
                    auto sanitized = sanitizeSuggestedFilename(pval);
                    if (!sanitized.empty()) {
                        plainFilename = std::move(sanitized);
                    }
                }
            }
        }
        if (semi == std::string_view::npos) {
            break;
        }
        pos = semi + 1;
    }

    if (extFilename) {
        return extFilename;
    }
    return plainFilename;
}

/**
 * Redact sensitive URL components (userinfo `user:pass@`, query `?...`, fragment `#...`)
 * and neutralize control characters before writing a URL to logs.
 */
[[nodiscard]] inline std::string redactUrlForLog(std::string_view url) {
    // Strip query and fragment first.
    const auto qfPos = url.find_first_of("?#");
    const std::string_view withoutQuery =
        (qfPos == std::string_view::npos) ? url : url.substr(0, qfPos);

    std::string redacted;
    redacted.reserve(withoutQuery.size());

    const auto schemePos = withoutQuery.find("://");
    if (schemePos != std::string_view::npos) {
        const std::size_t authStart = schemePos + 3;
        const std::string_view afterScheme = withoutQuery.substr(authStart);
        // Do not stop at '\' before checking '@' so backslash-prefixed userinfo is still stripped.
        const auto authEndRel = afterScheme.find('/');
        const std::string_view authority = (authEndRel == std::string_view::npos)
                                               ? afterScheme
                                               : afterScheme.substr(0, authEndRel);
        const std::string_view remainder = (authEndRel == std::string_view::npos)
                                               ? std::string_view{}
                                               : afterScheme.substr(authEndRel);

        redacted.append(withoutQuery.substr(0, authStart));
        const auto atPos = authority.rfind('@');
        if (atPos != std::string_view::npos) {
            redacted.append(authority.substr(atPos + 1));
        } else {
            redacted.append(authority);
        }
        redacted.append(remainder);
    } else {
        // Malformed URL without scheme: strip any userinfo prefix before the first '/'.
        const auto slashPos = withoutQuery.find('/');
        const std::string_view prefix =
            (slashPos == std::string_view::npos) ? withoutQuery : withoutQuery.substr(0, slashPos);
        const std::string_view remainder = (slashPos == std::string_view::npos)
                                               ? std::string_view{}
                                               : withoutQuery.substr(slashPos);
        const auto atPos = prefix.rfind('@');
        if (atPos != std::string_view::npos) {
            redacted.append(prefix.substr(atPos + 1));
            redacted.append(remainder);
        } else {
            redacted.assign(withoutQuery);
        }
    }

    // Neutralize control characters to prevent log injection (using '_' so '?' never reappears).
    for (char& ch : redacted) {
        const auto uc = static_cast<unsigned char>(ch);
        if (uc < 0x20u || uc == 0x7Fu) {
            ch = '_';
        }
    }
    return redacted;
}

} // namespace yams::downloader
