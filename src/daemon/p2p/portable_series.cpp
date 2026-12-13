// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/daemon/p2p/portable_series.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>

#include <openssl/evp.h>

namespace yams::daemon::p2p {
namespace {

constexpr std::string_view kSeriesHashDomain = "yams-portable-series-v1";
constexpr std::string_view kSeriesIdPrefix = "series:";

char asciiLower(char ch) noexcept {
    return static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
}

bool asciiIStartsWith(std::string_view text, std::string_view prefix) noexcept {
    if (text.size() < prefix.size()) {
        return false;
    }
    for (std::size_t i = 0; i < prefix.size(); ++i) {
        if (asciiLower(text[i]) != asciiLower(prefix[i])) {
            return false;
        }
    }
    return true;
}

bool startsWith(std::string_view text, std::string_view prefix) noexcept {
    return text.size() >= prefix.size() && text.substr(0, prefix.size()) == prefix;
}

bool isWindowsDrivePrefix(std::string_view text) noexcept {
    return text.size() >= 3 && std::isalpha(static_cast<unsigned char>(text[0])) != 0 &&
           text[1] == ':' && (text[2] == '\\' || text[2] == '/');
}

std::string normalizeMetadataKey(std::string_view key) {
    std::string out;
    out.reserve(key.size());
    for (char ch : key) {
        if (ch == '_' || ch == '-') {
            continue;
        }
        out.push_back(asciiLower(ch));
    }
    return out;
}

std::string hexEncode(const std::array<unsigned char, 32>& digest) {
    static constexpr char kHex[] = "0123456789abcdef";
    std::string out;
    out.reserve(digest.size() * 2);
    for (unsigned char byte : digest) {
        out.push_back(kHex[(byte >> 4) & 0x0Fu]);
        out.push_back(kHex[byte & 0x0Fu]);
    }
    return out;
}

bool headBeatsLww(const SeriesHead& lhs, const SeriesHead& rhs) noexcept {
    return std::tie(lhs.lamport, lhs.writerId, lhs.contentHash, lhs.headId) >
           std::tie(rhs.lamport, rhs.writerId, rhs.contentHash, rhs.headId);
}

} // namespace

Result<std::string> makePortableSeriesId(std::string_view originNodeId,
                                         std::string_view logicalDocId) {
    if (originNodeId.empty()) {
        return Error{ErrorCode::InvalidArgument, "origin node id must not be empty"};
    }
    if (logicalDocId.empty()) {
        return Error{ErrorCode::InvalidArgument, "logical doc id must not be empty"};
    }

    std::string canonical;
    canonical.reserve(kSeriesHashDomain.size() + originNodeId.size() + logicalDocId.size() + 32);
    canonical.append(kSeriesHashDomain);
    canonical.push_back('\0');
    canonical.append(std::to_string(originNodeId.size()));
    canonical.push_back(':');
    canonical.append(originNodeId);
    canonical.push_back('\0');
    canonical.append(std::to_string(logicalDocId.size()));
    canonical.push_back(':');
    canonical.append(logicalDocId);

    std::array<unsigned char, 32> digest{};
    unsigned int digestLen = 0;
    if (EVP_Digest(canonical.data(), canonical.size(), digest.data(), &digestLen, EVP_sha256(),
                   nullptr) != 1 ||
        digestLen != digest.size()) {
        return Error{ErrorCode::InternalError, "failed to compute portable series digest"};
    }

    std::string seriesId;
    seriesId.reserve(kSeriesIdPrefix.size() + digest.size() * 2);
    seriesId.append(kSeriesIdPrefix);
    seriesId.append(hexEncode(digest));
    return seriesId;
}

bool isDeviceLocalPathKey(std::string_view key) noexcept {
    if (key.empty()) {
        return false;
    }
    const std::string normalized = normalizeMetadataKey(key);
    return normalized == "filepath" || normalized == "abspath" || normalized == "localpath" ||
           normalized == "devicepath" || normalized == "sourcepath" || normalized == "workingdir" ||
           normalized == "hostname";
}

bool hasDeviceLocalPathPrefix(std::string_view value) noexcept {
    while (!value.empty() && std::isspace(static_cast<unsigned char>(value.front())) != 0) {
        value.remove_prefix(1);
    }
    if (value.empty()) {
        return false;
    }

    if (asciiIStartsWith(value, "file://")) {
        value.remove_prefix(7);
        // Handle file:///C:/... style URLs by stripping the leading slash before drive letter.
        if (value.size() >= 4 && value[0] == '/' && isWindowsDrivePrefix(value.substr(1))) {
            return true;
        }
    }

    if (isWindowsDrivePrefix(value)) {
        return true;
    }

    if (asciiIStartsWith(value, "/Users/")) {
        return true;
    }

    return startsWith(value, "/home/") || startsWith(value, "/var/mobile/") ||
           startsWith(value, "/private/var/mobile/") || startsWith(value, "/data/user/") ||
           startsWith(value, "/storage/emulated/");
}

std::map<std::string, std::string>
sanitizePortableMetadata(const std::map<std::string, std::string>& meta) {
    std::map<std::string, std::string> sanitized;
    for (const auto& [key, value] : meta) {
        if (isDeviceLocalPathKey(key) || hasDeviceLocalPathPrefix(value)) {
            continue;
        }
        sanitized.emplace(key, value);
    }
    return sanitized;
}

nlohmann::json sanitizePortableMetadata(const nlohmann::json& meta) {
    if (meta.is_object()) {
        nlohmann::json sanitized = nlohmann::json::object();
        for (const auto& [key, value] : meta.items()) {
            if (isDeviceLocalPathKey(key)) {
                continue;
            }
            if (value.is_string() &&
                hasDeviceLocalPathPrefix(value.get_ref<const std::string&>())) {
                continue;
            }
            sanitized[key] = sanitizePortableMetadata(value);
        }
        return sanitized;
    }

    if (meta.is_array()) {
        nlohmann::json sanitized = nlohmann::json::array();
        for (const auto& item : meta) {
            if (item.is_string() && hasDeviceLocalPathPrefix(item.get_ref<const std::string&>())) {
                continue;
            }
            sanitized.push_back(sanitizePortableMetadata(item));
        }
        return sanitized;
    }

    return meta;
}

SeriesForkResolution resolveSeriesHeads(const RingPolicy& policy,
                                        const std::vector<SeriesHead>& heads) {
    SeriesForkResolution result{};
    if (heads.empty()) {
        return result;
    }

    // Deduplicate heads by headId deterministically.
    std::map<std::string, SeriesHead> uniqueById;
    for (const auto& head : heads) {
        auto it = uniqueById.find(head.headId);
        if (it == uniqueById.end() || headBeatsLww(head, it->second)) {
            uniqueById[head.headId] = head;
        }
    }

    // Any head referenced in another head's parents list is superseded.
    std::set<std::string> supersededIds;
    for (const auto& [id, head] : uniqueById) {
        (void)id;
        for (const auto& parentId : head.parents) {
            supersededIds.insert(parentId);
        }
    }

    std::vector<SeriesHead> tips;
    tips.reserve(uniqueById.size());
    for (const auto& [id, head] : uniqueById) {
        if (supersededIds.find(id) == supersededIds.end()) {
            tips.push_back(head);
        }
    }

    // Defensive fallback if malformed cyclic parent links superseded every head.
    if (tips.empty()) {
        for (const auto& [id, head] : uniqueById) {
            (void)id;
            tips.push_back(head);
        }
    }

    std::sort(tips.begin(), tips.end(), headBeatsLww);

    if (policy.conflictPolicy == ConflictPolicy::KeepForks) {
        result.isForked = tips.size() >= 2;
        result.selectedHead = tips.front();
        result.activeHeads = std::move(tips);
    } else {
        result.isForked = false;
        result.selectedHead = tips.front();
        result.activeHeads.push_back(tips.front());
    }

    return result;
}

} // namespace yams::daemon::p2p
