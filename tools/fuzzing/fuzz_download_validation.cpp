// SPDX-License-Identifier: GPL-3.0-or-later
// LibFuzzer target for downloader URL, HTTP header, Content-Disposition, and log-redaction
// containment validators (include/yams/downloader/url_validation.hpp).

#include <yams/downloader/url_validation.hpp>

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <string_view>

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    const std::string_view input(reinterpret_cast<const char*>(data), size);

    // 1. URL parsing & containment invariants
    if (auto parsed = yams::downloader::parseAndValidateDownloadUrl(input); parsed.has_value()) {
        const auto& u = parsed.value();
        // Scheme must strictly be lowercase http or https.
        if (u.scheme != "http" && u.scheme != "https") {
            std::abort();
        }
        // Host must be non-empty and free of backslashes, userinfo, and control chars.
        if (u.host.empty() || u.host.find('\\') != std::string::npos ||
            u.host.find('@') != std::string::npos || u.host.find('%') != std::string::npos) {
            std::abort();
        }
        for (char ch : input) {
            const auto uc = static_cast<unsigned char>(ch);
            if (uc <= 0x20u || uc == 0x7Fu) {
                std::abort();
            }
        }
    }

    // 2. HTTP header validation invariants
    const std::size_t split = size / 2;
    const std::string_view hdrName = input.substr(0, split);
    const std::string_view hdrVal = input.substr(split);
    if (auto hdrRes = yams::downloader::validateHttpHeader(hdrName, hdrVal); hdrRes.has_value()) {
        if (hdrName.empty()) {
            std::abort();
        }
        for (char ch : hdrName) {
            if (ch == '\r' || ch == '\n' || ch == '\0' || ch == ':') {
                std::abort();
            }
        }
        for (char ch : hdrVal) {
            if (ch == '\r' || ch == '\n' || ch == '\0') {
                std::abort();
            }
        }
    }

    // 3. Content-Disposition & filename sanitization invariants
    const auto sanitized = yams::downloader::sanitizeSuggestedFilename(input);
    if (sanitized.size() > 255 || sanitized == "." || sanitized == ".." ||
        sanitized.find('/') != std::string::npos || sanitized.find('\\') != std::string::npos ||
        sanitized.find(':') != std::string::npos) {
        std::abort();
    }
    for (char ch : sanitized) {
        const auto uc = static_cast<unsigned char>(ch);
        if (uc < 0x20u || uc == 0x7Fu) {
            std::abort();
        }
    }

    auto checkCd = [](std::string_view headerVal) {
        if (auto cd = yams::downloader::parseContentDispositionFilename(headerVal);
            cd.has_value()) {
            const auto& fname = *cd;
            if (fname.empty() || fname.size() > 255 || fname == "." || fname == ".." ||
                fname.find('/') != std::string::npos || fname.find('\\') != std::string::npos ||
                fname.find(':') != std::string::npos) {
                std::abort();
            }
            for (char ch : fname) {
                const auto uc = static_cast<unsigned char>(ch);
                if (uc < 0x20u || uc == 0x7Fu) {
                    std::abort();
                }
            }
        }
    };
    checkCd(input);
    std::string extHeader = "attachment; filename*=UTF-8''";
    extHeader.append(input);
    checkCd(extHeader);

    // 4. URL log redaction invariants (no query, no fragment, no control chars)
    const auto redacted = yams::downloader::redactUrlForLog(input);
    if (redacted.find('?') != std::string::npos || redacted.find('#') != std::string::npos) {
        std::abort();
    }
    for (char ch : redacted) {
        const auto uc = static_cast<unsigned char>(ch);
        if (uc < 0x20u || uc == 0x7Fu) {
            std::abort();
        }
    }

    return 0;
}
