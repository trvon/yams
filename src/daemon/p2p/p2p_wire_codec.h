// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

// Internal C++20/23 wire codec helpers shared across p2p_protocol.cpp, p2p_delta.cpp, and
// p2p_manager.cpp. Keeps JSON field validation, commitment encoding, and query request/response
// framing in one single-source-of-truth location.

#include <yams/daemon/p2p/p2p_protocol.h>

#include "p2p_json.h"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace yams::daemon::p2p::detail {

inline std::optional<std::string_view> stringFieldView(const Json& json, std::string_view key) {
    if (!json.is_object()) {
        return std::nullopt;
    }
    const auto it = json.find(key);
    if (it == json.end() || !it->is_string()) {
        return std::nullopt;
    }
    return it->get_ref<const std::string&>();
}

inline Result<Json> parseQueryJsonFrame(std::span<const std::byte> frame) {
    const std::string_view text(reinterpret_cast<const char*>(frame.data()), frame.size());
    if (exceedsJsonNestingDepth(text, kMaxP2pJsonNestingDepth)) {
        return Error{ErrorCode::ValidationError, "p2p JSON exceeds maximum nesting depth"};
    }
    auto parsed = Json::parse(text, nullptr, false);
    if (parsed.is_discarded() || !parsed.is_object()) {
        return Error{ErrorCode::SerializationError, "invalid JSON in P2P query response"};
    }
    return parsed;
}

inline Result<Json> readQueryJson(FrameSource& frames, std::chrono::milliseconds timeout) {
    auto frame = frames.readFrame(timeout, kP2pMaxControlFrameBytes);
    if (!frame) {
        return frame.error();
    }
    return parseQueryJsonFrame(frame.value());
}

inline Result<void> writeQueryJson(FrameSource& frames, const Json& json,
                                   std::chrono::milliseconds timeout) {
    try {
        const std::string text =
            json.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
        return frames.writeFrame(std::span<const std::byte>(
                                     reinterpret_cast<const std::byte*>(text.data()), text.size()),
                                 timeout, kP2pMaxControlFrameBytes);
    } catch (const std::exception& error) {
        return Error{ErrorCode::SerializationError, error.what()};
    }
}

inline Json encodeCommitments(
    const std::map<memory_sync::NodeId, memory_sync::WriterHistoryCommitment>& commitments) {
    Json array = Json::array();
    for (const auto& [writer, commitment] : commitments) {
        array.push_back({{"writer_id", writer},
                         {"counter", commitment.counter},
                         {"digest", commitment.digest}});
    }
    return array;
}

inline Result<std::map<memory_sync::NodeId, memory_sync::WriterHistoryCommitment>>
decodeCommitments(const Json& entries, const memory_sync::VersionVector* matchVersion = nullptr) {
    try {
        if (!entries.is_array() || entries.size() > kMaxP2pReplicationWriters) {
            return Error{ErrorCode::ValidationError, "p2p commitment list violates writer bounds"};
        }
        std::map<memory_sync::NodeId, memory_sync::WriterHistoryCommitment> result;
        for (const auto& entry : entries) {
            auto writer = entry.at("writer_id").get<std::string>();
            memory_sync::WriterHistoryCommitment commitment{
                .counter = unsignedField<std::uint64_t>(entry, "counter"),
                .digest = entry.at("digest").get<std::string>()};
            if (writer.empty() || writer.size() > kMaxP2pIdentityBytes || commitment.counter == 0 ||
                (matchVersion != nullptr && commitment.counter != matchVersion->get(writer)) ||
                !memory_sync::isSha256Digest(commitment.digest) ||
                !result.emplace(std::move(writer), std::move(commitment)).second) {
                return Error{ErrorCode::ValidationError, "p2p history commitment is invalid"};
            }
        }
        return result;
    } catch (const std::exception& error) {
        return Error{ErrorCode::ValidationError,
                     std::string("invalid p2p commitments: ") + error.what()};
    }
}

inline bool validVersionVectorBounds(const memory_sync::VersionVector& vv) noexcept {
    if (vv.counters().size() > kMaxP2pReplicationWriters) {
        return false;
    }
    return std::ranges::all_of(vv.counters(), [](const auto& entry) {
        return !entry.first.empty() && entry.first.size() <= kMaxP2pIdentityBytes;
    });
}

inline Result<P2pRemoteSearchRequest> parseRemoteSearchRequest(const Json& req) {
    const auto query = stringFieldView(req, "query");
    if (!query || query->empty() || query->size() > kMaxP2pRemoteSearchQueryBytes) {
        return Error{ErrorCode::ValidationError, "query must be a non-empty string <= 1024 bytes"};
    }
    std::size_t limit = 20;
    if (const auto limitIt = req.find("limit"); limitIt != req.end()) {
        if (!limitIt->is_number_unsigned()) {
            return Error{ErrorCode::ValidationError, "limit must be an unsigned integer"};
        }
        limit = static_cast<std::size_t>(
            std::clamp<std::uint64_t>(limitIt->get<std::uint64_t>(), 1U, kMaxP2pRemoteSearchLimit));
    }
    std::vector<std::string> tags;
    if (const auto tagsIt = req.find("tags"); tagsIt != req.end()) {
        if (!tagsIt->is_array() || tagsIt->size() > kMaxP2pRemoteSearchTags) {
            return Error{ErrorCode::ValidationError, "tags must be an array of at most 32 strings"};
        }
        tags.reserve(tagsIt->size());
        for (const auto& entry : *tagsIt) {
            if (!entry.is_string() || entry.get_ref<const std::string&>().empty() ||
                entry.get_ref<const std::string&>().size() > kMaxP2pIdentityBytes) {
                return Error{ErrorCode::ValidationError, "invalid tag entry in remote_search"};
            }
            tags.push_back(entry.get<std::string>());
        }
    }
    std::string searchType = "hybrid";
    if (const auto stIt = req.find("search_type"); stIt != req.end()) {
        if (!stIt->is_string()) {
            return Error{ErrorCode::ValidationError, "search_type must be a string"};
        }
        const auto& rawType = stIt->get_ref<const std::string&>();
        if (!rawType.empty() && rawType != "hybrid" && rawType != "semantic" && rawType != "fts") {
            return Error{ErrorCode::ValidationError, "unsupported search_type"};
        }
        if (!rawType.empty()) {
            searchType = rawType;
        }
    }
    return P2pRemoteSearchRequest{
        .query = std::string(*query),
        .limit = limit,
        .tags = std::move(tags),
        .searchType = std::move(searchType),
    };
}

inline Result<P2pRemoteFetchRequest> parseRemoteFetchRequest(const Json& req) {
    const auto hash = stringFieldView(req, "hash");
    if (!hash || !memory_sync::isSha256Digest(*hash)) {
        return Error{ErrorCode::ValidationError, "hash must be a 64-character hex SHA-256 digest"};
    }
    std::size_t maxBytes = kP2pMaxValuePayloadBytes;
    if (const auto maxIt = req.find("max_bytes"); maxIt != req.end()) {
        if (!maxIt->is_number_unsigned()) {
            return Error{ErrorCode::ValidationError, "max_bytes must be an unsigned integer"};
        }
        const auto rawMax = maxIt->get<std::uint64_t>();
        if (rawMax == 0) {
            return Error{ErrorCode::ValidationError, "max_bytes must be positive"};
        }
        maxBytes =
            static_cast<std::size_t>(std::min<std::uint64_t>(rawMax, kP2pMaxValuePayloadBytes));
    }
    return P2pRemoteFetchRequest{.hash = std::string(*hash), .maxBytes = maxBytes};
}

} // namespace yams::daemon::p2p::detail
