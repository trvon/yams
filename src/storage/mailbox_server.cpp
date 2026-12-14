// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <yams/storage/mailbox_server.h>

#include <yams/common/string_utils.h>
#include <yams/crypto/encoding.h>
#include <yams/crypto/kdf.h>
#include <yams/crypto/openssl_raii.h>

#include <nlohmann/json.hpp>
#include <boost/asio/buffer.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/address.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/read_until.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/streambuf.hpp>
#include <boost/asio/write.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cstring>
#include <future>
#include <limits>
#include <sstream>
#include <thread>
#include <utility>

namespace yams::storage {

namespace {

using Sha256Digest = std::array<std::uint8_t, 32>;

Result<Sha256Digest> sha256Digest(std::span<const std::byte> data) {
    return yams::crypto::sha256Raw(std::span<const std::uint8_t>(
        reinterpret_cast<const std::uint8_t*>(data.data()), data.size()));
}

Result<Sha256Digest> sha256Digest(std::string_view text) {
    return yams::crypto::sha256Raw(text);
}

std::optional<Sha256Digest> parseSha256Hex(std::string_view hex) {
    if (hex.size() != 64) {
        return std::nullopt;
    }
    auto decoded = yams::crypto::hexDecode(hex, true);
    if (!decoded || decoded->size() != 32) {
        return std::nullopt;
    }
    Sha256Digest digest{};
    std::memcpy(digest.data(), decoded->data(), digest.size());
    return digest;
}

using yams::common::asciiToLowerCopy;
using yams::common::trimCopy;

std::vector<std::byte> toBytes(std::string_view text) {
    std::vector<std::byte> out(text.size());
    if (!text.empty()) {
        std::memcpy(out.data(), text.data(), text.size());
    }
    return out;
}

MailboxHttpResponse makeJsonResponse(int statusCode, std::string reasonPhrase,
                                     const nlohmann::json& payload, bool headOnly = false) {
    MailboxHttpResponse resp;
    resp.statusCode = statusCode;
    resp.reasonPhrase = std::move(reasonPhrase);
    const std::string serialized = payload.dump();
    resp.headers["Content-Type"] = "application/json";
    resp.headers["Content-Length"] = std::to_string(serialized.size());
    if (!headOnly) {
        resp.body = toBytes(serialized);
    }
    return resp;
}

MailboxHttpResponse makeErrorResponse(int statusCode, std::string reasonPhrase,
                                      std::string_view errorCode, bool headOnly = false) {
    return makeJsonResponse(statusCode, std::move(reasonPhrase),
                            nlohmann::json{{"error", errorCode}}, headOnly);
}

std::optional<std::string_view>
findHeader(const std::unordered_map<std::string, std::string>& headers,
           std::string_view lowerName) {
    for (const auto& [k, v] : headers) {
        if (k.size() == lowerName.size() && asciiToLowerCopy(k) == lowerName) {
            return std::string_view(v);
        }
    }
    return std::nullopt;
}

std::optional<std::string>
extractCapabilityToken(const std::unordered_map<std::string, std::string>& headers) {
    if (auto auth = findHeader(headers, "authorization")) {
        const auto trimmed = trimCopy(*auth);
        constexpr std::string_view kBearer = "bearer ";
        if (trimmed.size() > kBearer.size() &&
            asciiToLowerCopy(std::string_view(trimmed).substr(0, kBearer.size())) == kBearer) {
            auto token = trimCopy(std::string_view(trimmed).substr(kBearer.size()));
            if (!token.empty()) {
                return token;
            }
        }
    }
    if (auto xToken = findHeader(headers, "x-mailbox-token")) {
        auto token = trimCopy(*xToken);
        if (!token.empty()) {
            return token;
        }
    }
    return std::nullopt;
}

bool validateMailboxId(std::string_view id) noexcept {
    if (id.empty() || id.size() > 128 || id == "." || id == "..") {
        return false;
    }
    for (const unsigned char ch : id) {
        const bool ok = (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
                        (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' || ch == '.';
        if (!ok) {
            return false;
        }
    }
    return true;
}

bool validateObjectKey(std::string_view key) noexcept {
    if (key.empty() || key.size() > kMaxMailboxKeyBytes) {
        return false;
    }
    if (key.front() == '/' || key.back() == '/') {
        return false;
    }
    std::size_t segStart = 0;
    for (std::size_t i = 0; i <= key.size(); ++i) {
        if (i < key.size()) {
            const unsigned char ch = static_cast<unsigned char>(key[i]);
            if (ch == 0 || ch == '\\' || ch < 0x20 || ch == 0x7f) {
                return false;
            }
            if (ch != '/') {
                continue;
            }
        }
        const auto segment = key.substr(segStart, i - segStart);
        if (segment.empty() || segment == "." || segment == "..") {
            return false;
        }
        segStart = i + 1;
    }
    return true;
}

bool validatePrefixParam(std::string_view prefix) noexcept {
    if (prefix.empty()) {
        return true;
    }
    if (prefix.size() > kMaxMailboxKeyBytes || prefix.front() == '/') {
        return false;
    }
    std::size_t segStart = 0;
    for (std::size_t i = 0; i <= prefix.size(); ++i) {
        if (i < prefix.size()) {
            const unsigned char ch = static_cast<unsigned char>(prefix[i]);
            if (ch == 0 || ch == '\\' || ch < 0x20 || ch == 0x7f) {
                return false;
            }
            if (ch != '/') {
                continue;
            }
        }
        const auto segment = prefix.substr(segStart, i - segStart);
        if (segment == "." || segment == "..") {
            return false;
        }
        if (segment.empty() && i < prefix.size()) {
            return false;
        }
        segStart = i + 1;
    }
    return true;
}

bool isMutableControlKey(std::string_view key) noexcept {
    return key == "head" || key.starts_with("checkpoint/") || key.starts_with("ack/");
}

bool isImmutableDataKey(std::string_view key) noexcept {
    return key.starts_with("index/") || key.starts_with("blob/");
}

std::string formatQuotedEtag(const Sha256Digest& digest) {
    std::string etag;
    etag.reserve(66);
    etag.push_back('"');
    etag.append(yams::crypto::hexEncode(digest));
    etag.push_back('"');
    return etag;
}

std::string stripWeakAndQuotes(std::string_view tag) {
    std::string trimmed = trimCopy(tag);
    std::string_view sv(trimmed);
    if (sv.size() >= 2 && (sv[0] == 'W' || sv[0] == 'w') && sv[1] == '/') {
        trimmed = trimCopy(sv.substr(2));
        sv = trimmed;
    }
    if (sv.size() >= 2 && sv.front() == '"' && sv.back() == '"') {
        return std::string(sv.substr(1, sv.size() - 2));
    }
    return trimmed;
}

bool etagMatchesIfNoneMatch(std::string_view currentEtag, std::string_view ifNoneMatchHeader) {
    const auto trimmed = trimCopy(ifNoneMatchHeader);
    if (trimmed == "*") {
        return true;
    }
    const auto canonicalCurrent = stripWeakAndQuotes(currentEtag);
    std::size_t pos = 0;
    while (pos < trimmed.size()) {
        const auto comma = trimmed.find(',', pos);
        const auto item = (comma == std::string::npos)
                              ? std::string_view(trimmed).substr(pos)
                              : std::string_view(trimmed).substr(pos, comma - pos);
        if (stripWeakAndQuotes(item) == canonicalCurrent) {
            return true;
        }
        if (comma == std::string_view::npos) {
            break;
        }
        pos = comma + 1;
    }
    return false;
}

bool parseQueryParams(std::string_view query,
                      std::unordered_map<std::string, std::string>& outParams) {
    std::size_t pos = 0;
    while (pos < query.size()) {
        const auto amp = query.find('&', pos);
        const auto pair =
            (amp == std::string_view::npos) ? query.substr(pos) : query.substr(pos, amp - pos);
        if (!pair.empty()) {
            const auto eq = pair.find('=');
            const auto rawKey = (eq == std::string_view::npos) ? pair : pair.substr(0, eq);
            const auto rawVal =
                (eq == std::string_view::npos) ? std::string_view{} : pair.substr(eq + 1);
            auto decodedKey = yams::common::percentDecode(rawKey, true);
            auto decodedVal = yams::common::percentDecode(rawVal, true);
            if (!decodedKey || !decodedVal) {
                return false;
            }
            outParams[std::move(*decodedKey)] = std::move(*decodedVal);
        }
        if (amp == std::string_view::npos) {
            break;
        }
        pos = amp + 1;
    }
    return true;
}

} // namespace

struct MailboxService::MailboxEntry {
    struct ObjectMeta {
        std::uint64_t sizeBytes{0};
        std::string etag;
    };

    mutable std::mutex mutex;
    std::string mailboxId;
    Sha256Digest readTokenHash{};
    Sha256Digest writeTokenHash{};
    Sha256Digest ownerTokenHash{};
    std::uint64_t maxQuotaBytes{0};
    std::uint64_t usedBytes{0};
    std::unordered_map<std::string, ObjectMeta> objects;

    [[nodiscard]] MailboxRole authenticate(const Sha256Digest& presentedHash) const noexcept {
        // Evaluate all three in constant time to avoid timing side channels between roles.
        const bool isOwner = yams::crypto::constantTimeEqual(presentedHash, ownerTokenHash);
        const bool isWriter = yams::crypto::constantTimeEqual(presentedHash, writeTokenHash);
        const bool isReader = yams::crypto::constantTimeEqual(presentedHash, readTokenHash);
        if (isOwner) {
            return MailboxRole::Owner;
        }
        if (isWriter) {
            return MailboxRole::Writer;
        }
        if (isReader) {
            return MailboxRole::Reader;
        }
        return MailboxRole::None;
    }
};

MailboxService::MailboxService(std::shared_ptr<IStorageBackend> backend)
    : backend_(std::move(backend)) {}

MailboxService::~MailboxService() = default;

std::string MailboxService::hashToken(std::string_view plaintextToken) {
    auto digest = sha256Digest(plaintextToken);
    if (!digest) {
        return {};
    }
    return yams::crypto::hexEncode(digest.value());
}

Result<void> MailboxService::registerMailbox(MailboxConfig config) {
    if (!backend_) {
        return Error{ErrorCode::InvalidState, "mailbox storage backend is null"};
    }
    if (!validateMailboxId(config.mailboxId)) {
        return Error{ErrorCode::InvalidArgument, "invalid mailbox identifier"};
    }
    auto readHash = parseSha256Hex(config.readTokenSha256Hex);
    auto writeHash = parseSha256Hex(config.writeTokenSha256Hex);
    auto ownerHash = parseSha256Hex(config.ownerTokenSha256Hex);
    if (!readHash || !writeHash || !ownerHash) {
        return Error{ErrorCode::InvalidArgument,
                     "mailbox capability token hashes must be 64-character hex SHA-256 digests"};
    }
    if (*readHash == *writeHash || *readHash == *ownerHash || *writeHash == *ownerHash) {
        return Error{ErrorCode::InvalidArgument,
                     "mailbox read, write, and owner capability tokens must be distinct"};
    }

    auto entry = std::make_shared<MailboxEntry>();
    entry->mailboxId = config.mailboxId;
    entry->readTokenHash = *readHash;
    entry->writeTokenHash = *writeHash;
    entry->ownerTokenHash = *ownerHash;
    entry->maxQuotaBytes = config.maxQuotaBytes;

    // Rehydrate existing object sizes and ETags for accurate quota tracking across restarts.
    const std::string prefix = entry->mailboxId + "/";
    auto listed = backend_->list(prefix);
    if (!listed) {
        return listed.error();
    }
    for (const auto& fullKey : listed.value()) {
        if (!fullKey.starts_with(prefix)) {
            continue;
        }
        const std::string logicalKey = fullKey.substr(prefix.size());
        if (logicalKey.empty()) {
            continue;
        }
        auto data = backend_->retrieve(fullKey);
        if (!data) {
            if (data.error().code == ErrorCode::ChunkNotFound ||
                data.error().code == ErrorCode::NotFound) {
                continue;
            }
            return data.error();
        }
        auto digest = sha256Digest(data.value());
        if (!digest) {
            return digest.error();
        }
        const auto sz = static_cast<std::uint64_t>(data.value().size());
        entry->usedBytes += sz;
        entry->objects[logicalKey] = MailboxEntry::ObjectMeta{
            sz,
            formatQuotedEtag(digest.value()),
        };
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (mailboxes_.find(entry->mailboxId) != mailboxes_.end()) {
        return Error{ErrorCode::InvalidArgument, "mailbox already registered"};
    }
    const std::string key = entry->mailboxId;
    mailboxes_.emplace(key, std::move(entry));
    return {};
}

Result<void> MailboxService::unregisterMailbox(std::string_view mailboxId) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = mailboxes_.find(std::string(mailboxId));
    if (it == mailboxes_.end()) {
        return Error{ErrorCode::NotFound, "mailbox not registered"};
    }
    mailboxes_.erase(it);
    return {};
}

Result<MailboxQuotaStats> MailboxService::getQuotaStats(std::string_view mailboxId) const {
    std::shared_ptr<MailboxEntry> entry;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = mailboxes_.find(std::string(mailboxId));
        if (it == mailboxes_.end()) {
            return Error{ErrorCode::NotFound, "mailbox not registered"};
        }
        entry = it->second;
    }
    std::lock_guard<std::mutex> entryLock(entry->mutex);
    return MailboxQuotaStats{
        entry->usedBytes,
        entry->maxQuotaBytes,
        entry->objects.size(),
    };
}

std::optional<MailboxHttpResponse>
MailboxService::authenticateRequestHeaders(const MailboxHttpRequest& request) const {
    const std::string method = asciiToLowerCopy(request.method);
    const bool headOnly = (method == "head");

    if (request.target.empty() || request.target.front() != '/' ||
        request.target.find('\0') != std::string::npos) {
        return makeErrorResponse(400, "Bad Request", "invalid_target", headOnly);
    }

    const auto qPos = request.target.find('?');
    const std::string_view rawPath = (qPos == std::string::npos)
                                         ? std::string_view(request.target)
                                         : std::string_view(request.target).substr(0, qPos);
    const std::string_view afterLeadingSlash = rawPath.substr(1);
    const auto slashPos = afterLeadingSlash.find('/');
    const std::string_view rawMailboxId = (slashPos == std::string_view::npos)
                                              ? afterLeadingSlash
                                              : afterLeadingSlash.substr(0, slashPos);

    auto decodedMailboxId = yams::common::percentDecode(rawMailboxId);
    if (!decodedMailboxId || !validateMailboxId(*decodedMailboxId)) {
        return makeErrorResponse(400, "Bad Request", "invalid_mailbox_id", headOnly);
    }

    auto presentedToken = extractCapabilityToken(request.headers);
    if (!presentedToken) {
        return makeErrorResponse(404, "Not Found", "not_found", headOnly);
    }
    auto presentedHash = sha256Digest(*presentedToken);
    if (!presentedHash) {
        return makeErrorResponse(500, "Internal Server Error", "hash_failed", headOnly);
    }

    std::shared_ptr<MailboxEntry> entryPtr;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = mailboxes_.find(*decodedMailboxId);
        if (it == mailboxes_.end()) {
            return makeErrorResponse(404, "Not Found", "not_found", headOnly);
        }
        entryPtr = it->second;
    }

    std::lock_guard<std::mutex> entryLock(entryPtr->mutex);
    if (entryPtr->authenticate(presentedHash.value()) == MailboxRole::None) {
        return makeErrorResponse(404, "Not Found", "not_found", headOnly);
    }
    return std::nullopt;
}

MailboxHttpResponse MailboxService::handleRequest(const MailboxHttpRequest& request) {
    const std::string method = asciiToLowerCopy(request.method);
    const bool headOnly = (method == "head");

    // Reject targets without leading '/', or containing NUL bytes.
    if (request.target.empty() || request.target.front() != '/' ||
        request.target.find('\0') != std::string::npos) {
        return makeErrorResponse(400, "Bad Request", "invalid_target", headOnly);
    }

    const auto qPos = request.target.find('?');
    const std::string_view rawPath = (qPos == std::string::npos)
                                         ? std::string_view(request.target)
                                         : std::string_view(request.target).substr(0, qPos);
    const std::string_view rawQuery = (qPos == std::string::npos)
                                          ? std::string_view{}
                                          : std::string_view(request.target).substr(qPos + 1);

    const std::string_view afterLeadingSlash = rawPath.substr(1);
    const auto slashPos = afterLeadingSlash.find('/');
    const std::string_view rawMailboxId = (slashPos == std::string_view::npos)
                                              ? afterLeadingSlash
                                              : afterLeadingSlash.substr(0, slashPos);
    const bool hasKeyPart = (slashPos != std::string_view::npos);
    const std::string_view rawObjectKey =
        hasKeyPart ? afterLeadingSlash.substr(slashPos + 1) : std::string_view{};

    auto decodedMailboxId = yams::common::percentDecode(rawMailboxId);
    if (!decodedMailboxId || !validateMailboxId(*decodedMailboxId)) {
        return makeErrorResponse(400, "Bad Request", "invalid_mailbox_id", headOnly);
    }

    // Authenticate before validating the object key so unauthenticated probes
    // cannot distinguish registered mailboxes from nonexistent ones.
    auto presentedToken = extractCapabilityToken(request.headers);
    if (!presentedToken) {
        return makeErrorResponse(404, "Not Found", "not_found", headOnly);
    }
    auto presentedHash = sha256Digest(*presentedToken);
    if (!presentedHash) {
        return makeErrorResponse(500, "Internal Server Error", "hash_failed", headOnly);
    }

    std::shared_ptr<MailboxEntry> entryPtr;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = mailboxes_.find(*decodedMailboxId);
        if (it == mailboxes_.end()) {
            return makeErrorResponse(404, "Not Found", "not_found", headOnly);
        }
        entryPtr = it->second;
    }

    std::lock_guard<std::mutex> entryLock(entryPtr->mutex);
    MailboxEntry& entry = *entryPtr;
    const MailboxRole role = entry.authenticate(presentedHash.value());
    if (role == MailboxRole::None) {
        return makeErrorResponse(404, "Not Found", "not_found", headOnly);
    }

    // Listing endpoint: GET /<mbox> or GET /<mbox>/
    if (!hasKeyPart || rawObjectKey.empty()) {
        if (method == "get") {
            return handleList(entry, rawQuery);
        }
        if (method == "put" || method == "delete" || method == "post") {
            if (role == MailboxRole::Reader ||
                (role == MailboxRole::Writer && (method == "delete" || method == "post"))) {
                return makeErrorResponse(403, "Forbidden", "forbidden", headOnly);
            }
            return makeErrorResponse(400, "Bad Request", "missing_object_key", headOnly);
        }
        return makeErrorResponse(405, "Method Not Allowed", "method_not_allowed", headOnly);
    }

    // Reject leading '/' in raw key (e.g. /<mbox>//secret) and decode percent escapes.
    if (rawObjectKey.front() == '/') {
        return makeErrorResponse(400, "Bad Request", "invalid_object_key", headOnly);
    }
    auto decodedKey = yams::common::percentDecode(rawObjectKey);
    if (!decodedKey || !validateObjectKey(*decodedKey)) {
        return makeErrorResponse(400, "Bad Request", "invalid_object_key", headOnly);
    }

    // Token rotation endpoint: POST /<mbox>/_rotate (owner-only).
    if (*decodedKey == "_rotate") {
        if (method == "post") {
            if (role != MailboxRole::Owner) {
                return makeErrorResponse(403, "Forbidden", "forbidden", headOnly);
            }
            return handleRotate(entry, request.body);
        }
        if (method == "put" || method == "delete") {
            if (role != MailboxRole::Owner) {
                return makeErrorResponse(403, "Forbidden", "forbidden", headOnly);
            }
            return makeErrorResponse(405, "Method Not Allowed", "method_not_allowed", headOnly);
        }
        return makeErrorResponse(404, "Not Found", "not_found", headOnly);
    }

    if (method == "get" || method == "head") {
        auto ifNoneMatch = findHeader(request.headers, "if-none-match");
        return handleGetOrHead(entry, *decodedKey, headOnly, ifNoneMatch);
    }
    if (method == "put") {
        if (role == MailboxRole::Reader) {
            return makeErrorResponse(403, "Forbidden", "forbidden", false);
        }
        return handlePut(entry, *decodedKey, request.body);
    }
    if (method == "delete") {
        if (role != MailboxRole::Owner) {
            return makeErrorResponse(403, "Forbidden", "forbidden", false);
        }
        return handleDelete(entry, *decodedKey);
    }
    if (method == "post") {
        if (role != MailboxRole::Owner) {
            return makeErrorResponse(403, "Forbidden", "forbidden", false);
        }
        return makeErrorResponse(405, "Method Not Allowed", "method_not_allowed", false);
    }

    return makeErrorResponse(405, "Method Not Allowed", "method_not_allowed", headOnly);
}

MailboxHttpResponse MailboxService::handleList(MailboxEntry& entry, std::string_view query) {
    std::unordered_map<std::string, std::string> params;
    if (!parseQueryParams(query, params)) {
        return makeErrorResponse(400, "Bad Request", "invalid_query");
    }

    if (auto ltIt = params.find("list-type"); ltIt != params.end() && ltIt->second != "2") {
        return makeErrorResponse(400, "Bad Request", "unsupported_list_type");
    }

    std::string prefix;
    if (auto pIt = params.find("prefix"); pIt != params.end()) {
        if (!validatePrefixParam(pIt->second)) {
            return makeErrorResponse(400, "Bad Request", "invalid_prefix");
        }
        prefix = pIt->second;
    }

    std::size_t maxKeys = kDefaultMailboxListLimit;
    if (auto mIt = params.find("max-keys"); mIt != params.end()) {
        std::size_t parsed = 0;
        const auto& val = mIt->second;
        const auto [ptr, ec] = std::from_chars(val.data(), val.data() + val.size(), parsed);
        if (ec != std::errc{} || ptr != val.data() + val.size() || parsed == 0) {
            return makeErrorResponse(400, "Bad Request", "invalid_max_keys");
        }
        maxKeys = std::min(parsed, kMaxMailboxListLimit);
    }

    std::optional<std::string_view> cursor;
    std::string cursorStorage;
    if (auto cIt = params.find("continuation-token"); cIt != params.end() && !cIt->second.empty()) {
        cursorStorage = cIt->second;
        cursor = cursorStorage;
    }

    const std::string mailboxPrefix = entry.mailboxId + "/";
    auto page = backend_->listPage(mailboxPrefix + prefix, cursor, maxKeys);
    if (!page) {
        return makeErrorResponse(500, "Internal Server Error", "storage_list_failed");
    }

    nlohmann::json keysJson = nlohmann::json::array();
    for (const auto& fullKey : page.value().keys) {
        if (fullKey.starts_with(mailboxPrefix)) {
            keysJson.push_back(fullKey.substr(mailboxPrefix.size()));
        }
    }

    const bool isTruncated = page.value().nextCursor.has_value();
    nlohmann::json body = {
        {"keys", std::move(keysJson)},
        {"isTruncated", isTruncated},
        {"keyCount", page.value().keys.size()},
        {"maxKeys", maxKeys},
    };
    if (isTruncated) {
        body["nextContinuationToken"] = *page.value().nextCursor;
    }
    return makeJsonResponse(200, "OK", body);
}

MailboxHttpResponse MailboxService::handleGetOrHead(MailboxEntry& entry, std::string_view key,
                                                    bool headOnly,
                                                    std::optional<std::string_view> ifNoneMatch) {
    const std::string keyStr(key);
    const std::string storageKey = entry.mailboxId + "/" + keyStr;

    auto cacheIt = entry.objects.find(keyStr);
    if (cacheIt != entry.objects.end()) {
        if (ifNoneMatch && etagMatchesIfNoneMatch(cacheIt->second.etag, *ifNoneMatch)) {
            MailboxHttpResponse resp;
            resp.statusCode = 304;
            resp.reasonPhrase = "Not Modified";
            resp.headers["ETag"] = cacheIt->second.etag;
            return resp;
        }
        if (headOnly) {
            MailboxHttpResponse resp;
            resp.statusCode = 200;
            resp.reasonPhrase = "OK";
            resp.headers["ETag"] = cacheIt->second.etag;
            resp.headers["Content-Type"] = "application/octet-stream";
            resp.headers["Content-Length"] = std::to_string(cacheIt->second.sizeBytes);
            return resp;
        }
    }

    auto retrieved = backend_->retrieve(storageKey);
    if (!retrieved) {
        if (retrieved.error().code == ErrorCode::NotFound ||
            retrieved.error().code == ErrorCode::FileNotFound ||
            retrieved.error().code == ErrorCode::ChunkNotFound) {
            if (cacheIt != entry.objects.end()) {
                entry.usedBytes = (entry.usedBytes >= cacheIt->second.sizeBytes)
                                      ? (entry.usedBytes - cacheIt->second.sizeBytes)
                                      : 0;
                entry.objects.erase(cacheIt);
            }
            return makeErrorResponse(404, "Not Found", "not_found", headOnly);
        }
        return makeErrorResponse(500, "Internal Server Error", "storage_read_failed", headOnly);
    }

    const auto& data = retrieved.value();
    auto digest = sha256Digest(data);
    if (!digest) {
        return makeErrorResponse(500, "Internal Server Error", "hash_failed", headOnly);
    }
    const std::string etag = formatQuotedEtag(digest.value());
    const auto sz = static_cast<std::uint64_t>(data.size());

    if (cacheIt == entry.objects.end()) {
        entry.usedBytes += sz;
        entry.objects.emplace(keyStr, MailboxEntry::ObjectMeta{sz, etag});
    } else if (cacheIt->second.etag != etag || cacheIt->second.sizeBytes != sz) {
        entry.usedBytes = (entry.usedBytes >= cacheIt->second.sizeBytes)
                              ? (entry.usedBytes - cacheIt->second.sizeBytes)
                              : 0;
        entry.usedBytes += sz;
        cacheIt->second = MailboxEntry::ObjectMeta{sz, etag};
    }

    if (ifNoneMatch && etagMatchesIfNoneMatch(etag, *ifNoneMatch)) {
        MailboxHttpResponse resp;
        resp.statusCode = 304;
        resp.reasonPhrase = "Not Modified";
        resp.headers["ETag"] = etag;
        return resp;
    }

    MailboxHttpResponse resp;
    resp.statusCode = 200;
    resp.reasonPhrase = "OK";
    resp.headers["ETag"] = etag;
    resp.headers["Content-Type"] = "application/octet-stream";
    resp.headers["Content-Length"] = std::to_string(data.size());
    if (!headOnly) {
        resp.body = std::move(retrieved.value());
    }
    return resp;
}

MailboxHttpResponse MailboxService::handlePut(MailboxEntry& entry, std::string_view key,
                                              const std::vector<std::byte>& body) {
    const bool isMutable = isMutableControlKey(key);
    const bool isImmutable = isImmutableDataKey(key);
    if (!isMutable && !isImmutable) {
        return makeErrorResponse(403, "Forbidden", "forbidden_key_namespace");
    }

    const std::string keyStr(key);
    const std::string storageKey = entry.mailboxId + "/" + keyStr;

    auto cacheIt = entry.objects.find(keyStr);
    bool exists = (cacheIt != entry.objects.end());
    if (!exists) {
        auto existsRes = backend_->exists(storageKey);
        if (!existsRes) {
            return makeErrorResponse(500, "Internal Server Error", "storage_exists_failed");
        }
        exists = existsRes.value();
    }

    if (isImmutable && exists) {
        return makeErrorResponse(409, "Conflict", "immutable_object_exists");
    }

    const std::uint64_t oldSize = (cacheIt != entry.objects.end()) ? cacheIt->second.sizeBytes : 0;
    const std::uint64_t newSize = static_cast<std::uint64_t>(body.size());
    const std::uint64_t baseUsed = (entry.usedBytes >= oldSize) ? (entry.usedBytes - oldSize) : 0;

    if (newSize > entry.maxQuotaBytes || baseUsed > entry.maxQuotaBytes - newSize) {
        return makeErrorResponse(507, "Insufficient Storage", "quota_exceeded");
    }

    auto stored = backend_->store(storageKey, body);
    if (!stored) {
        return makeErrorResponse(500, "Internal Server Error", "storage_write_failed");
    }

    auto digest = sha256Digest(body);
    if (!digest) {
        return makeErrorResponse(500, "Internal Server Error", "hash_failed");
    }
    const std::string etag = formatQuotedEtag(digest.value());
    entry.usedBytes = baseUsed + newSize;
    entry.objects[keyStr] = MailboxEntry::ObjectMeta{newSize, etag};

    MailboxHttpResponse resp;
    resp.statusCode = 200;
    resp.reasonPhrase = "OK";
    resp.headers["ETag"] = etag;
    resp.headers["Content-Length"] = "0";
    return resp;
}

MailboxHttpResponse MailboxService::handleDelete(MailboxEntry& entry, std::string_view key) {
    const std::string keyStr(key);
    const std::string storageKey = entry.mailboxId + "/" + keyStr;

    auto cacheIt = entry.objects.find(keyStr);
    bool exists = (cacheIt != entry.objects.end());
    if (!exists) {
        auto existsRes = backend_->exists(storageKey);
        if (!existsRes) {
            return makeErrorResponse(500, "Internal Server Error", "storage_exists_failed");
        }
        exists = existsRes.value();
    }

    if (!exists) {
        return makeErrorResponse(404, "Not Found", "not_found");
    }

    auto removed = backend_->remove(storageKey);
    if (!removed) {
        return makeErrorResponse(500, "Internal Server Error", "storage_delete_failed");
    }

    if (cacheIt != entry.objects.end()) {
        entry.usedBytes = (entry.usedBytes >= cacheIt->second.sizeBytes)
                              ? (entry.usedBytes - cacheIt->second.sizeBytes)
                              : 0;
        entry.objects.erase(cacheIt);
    }

    MailboxHttpResponse resp;
    resp.statusCode = 204;
    resp.reasonPhrase = "No Content";
    return resp;
}

MailboxHttpResponse MailboxService::handleRotate(MailboxEntry& entry,
                                                 const std::vector<std::byte>& body) {
    if (body.empty()) {
        return makeErrorResponse(400, "Bad Request", "empty_rotation_payload");
    }

    const std::string_view jsonText(reinterpret_cast<const char*>(body.data()), body.size());
    nlohmann::json parsed = nlohmann::json::parse(jsonText.begin(), jsonText.end(), nullptr, false);
    if (parsed.is_discarded() || !parsed.is_object()) {
        return makeErrorResponse(400, "Bad Request", "invalid_json");
    }

    std::optional<Sha256Digest> newRead;
    std::optional<Sha256Digest> newWrite;
    std::optional<Sha256Digest> newOwner;

    if (parsed.contains("readTokenSha256")) {
        if (!parsed["readTokenSha256"].is_string()) {
            return makeErrorResponse(400, "Bad Request", "invalid_read_token_hash");
        }
        newRead = parseSha256Hex(parsed["readTokenSha256"].get<std::string>());
        if (!newRead) {
            return makeErrorResponse(400, "Bad Request", "invalid_read_token_hash");
        }
    }
    if (parsed.contains("writeTokenSha256")) {
        if (!parsed["writeTokenSha256"].is_string()) {
            return makeErrorResponse(400, "Bad Request", "invalid_write_token_hash");
        }
        newWrite = parseSha256Hex(parsed["writeTokenSha256"].get<std::string>());
        if (!newWrite) {
            return makeErrorResponse(400, "Bad Request", "invalid_write_token_hash");
        }
    }
    if (parsed.contains("ownerTokenSha256")) {
        if (!parsed["ownerTokenSha256"].is_string()) {
            return makeErrorResponse(400, "Bad Request", "invalid_owner_token_hash");
        }
        newOwner = parseSha256Hex(parsed["ownerTokenSha256"].get<std::string>());
        if (!newOwner) {
            return makeErrorResponse(400, "Bad Request", "invalid_owner_token_hash");
        }
    }

    if (!newRead && !newWrite && !newOwner) {
        return makeErrorResponse(400, "Bad Request", "no_tokens_to_rotate");
    }

    const Sha256Digest finalRead = newRead ? *newRead : entry.readTokenHash;
    const Sha256Digest finalWrite = newWrite ? *newWrite : entry.writeTokenHash;
    const Sha256Digest finalOwner = newOwner ? *newOwner : entry.ownerTokenHash;
    if (finalRead == finalWrite || finalRead == finalOwner || finalWrite == finalOwner) {
        return makeErrorResponse(400, "Bad Request", "duplicate_capability_token");
    }

    entry.readTokenHash = finalRead;
    entry.writeTokenHash = finalWrite;
    entry.ownerTokenHash = finalOwner;

    return makeJsonResponse(200, "OK", nlohmann::json{{"rotated", true}});
}

// -----------------------------------------------------------------------------
// MailboxHttpServer (Boost.Asio thin HTTP/1.1 TCP listener)
// -----------------------------------------------------------------------------

struct MailboxHttpServer::Impl {
    using tcp = boost::asio::ip::tcp;

    class Connection : public std::enable_shared_from_this<Connection> {
    public:
        Connection(tcp::socket socket, std::shared_ptr<MailboxService> service,
                   std::size_t maxHeaderBytes, std::size_t maxBodyBytes,
                   std::uint32_t timeoutSeconds,
                   std::shared_ptr<std::atomic<std::size_t>> activeConnections)
            : socket_(std::move(socket)), timer_(socket_.get_executor()),
              service_(std::move(service)), maxHeaderBytes_(maxHeaderBytes),
              maxBodyBytes_(maxBodyBytes), timeoutSeconds_(timeoutSeconds),
              activeConnections_(std::move(activeConnections)), buffer_(maxHeaderBytes) {}

        ~Connection() {
            if (activeConnections_) {
                activeConnections_->fetch_sub(1, std::memory_order_acq_rel);
            }
        }

        void start() {
            armTimeout();
            readHeaders();
        }

    private:
        void armTimeout() {
            if (timeoutSeconds_ == 0) {
                return;
            }
            timer_.expires_after(std::chrono::seconds(timeoutSeconds_));
            auto self = shared_from_this();
            timer_.async_wait([self](const boost::system::error_code& ec) {
                if (!ec) {
                    self->closeQuietly();
                }
            });
        }

        void readHeaders() {
            auto self = shared_from_this();
            boost::asio::async_read_until(
                socket_, buffer_, "\r\n\r\n",
                [self](const boost::system::error_code& ec, std::size_t bytesTransferred) {
                    if (ec == boost::asio::error::not_found) {
                        self->writeResponse(makeErrorResponse(431,
                                                              "Request Header Fields Too Large",
                                                              "headers_too_large"),
                                            false);
                        return;
                    }
                    if (ec) {
                        self->closeQuietly();
                        return;
                    }
                    if (bytesTransferred > self->maxHeaderBytes_) {
                        self->writeResponse(makeErrorResponse(431,
                                                              "Request Header Fields Too Large",
                                                              "headers_too_large"),
                                            false);
                        return;
                    }
                    self->parseHeadersAndContinue(bytesTransferred);
                });
        }

        void parseHeadersAndContinue(std::size_t headerBytes) {
            std::string headerBlock(headerBytes, '\0');
            const auto copied = boost::asio::buffer_copy(boost::asio::buffer(headerBlock),
                                                         buffer_.data(), headerBytes);
            buffer_.consume(copied);

            const auto firstCrlf = headerBlock.find("\r\n");
            if (firstCrlf == std::string::npos) {
                writeResponse(makeErrorResponse(400, "Bad Request", "malformed_request_line"),
                              false);
                return;
            }

            const std::string_view requestLine(headerBlock.data(), firstCrlf);
            const auto sp1 = requestLine.find(' ');
            const auto sp2 = (sp1 == std::string_view::npos) ? std::string_view::npos
                                                             : requestLine.find(' ', sp1 + 1);
            if (sp1 == std::string_view::npos || sp2 == std::string_view::npos) {
                writeResponse(makeErrorResponse(400, "Bad Request", "malformed_request_line"),
                              false);
                return;
            }

            request_.method = std::string(requestLine.substr(0, sp1));
            request_.target = std::string(requestLine.substr(sp1 + 1, sp2 - sp1 - 1));
            const std::string_view httpVersion = requestLine.substr(sp2 + 1);
            if (!httpVersion.starts_with("HTTP/1.")) {
                writeResponse(makeErrorResponse(505, "HTTP Version Not Supported",
                                                "unsupported_http_version"),
                              false);
                return;
            }

            std::size_t contentLength = 0;
            bool sawContentLength = false;
            std::size_t pos = firstCrlf + 2;
            while (pos < headerBlock.size()) {
                const auto nextCrlf = headerBlock.find("\r\n", pos);
                if (nextCrlf == std::string::npos || nextCrlf == pos) {
                    break;
                }
                const std::string_view line(headerBlock.data() + pos, nextCrlf - pos);
                const auto colon = line.find(':');
                if (colon == std::string_view::npos) {
                    writeResponse(makeErrorResponse(400, "Bad Request", "malformed_header"), false);
                    return;
                }
                const std::string name = trimCopy(line.substr(0, colon));
                const std::string value = trimCopy(line.substr(colon + 1));
                const std::string lowerName = asciiToLowerCopy(name);
                if (lowerName == "transfer-encoding") {
                    writeResponse(
                        makeErrorResponse(501, "Not Implemented", "unsupported_transfer_encoding"),
                        false);
                    return;
                }
                if (lowerName == "content-length") {
                    if (sawContentLength) {
                        writeResponse(
                            makeErrorResponse(400, "Bad Request", "duplicate_content_length"),
                            false);
                        return;
                    }
                    sawContentLength = true;
                    std::size_t parsedLen = 0;
                    const auto [ptr, ec] =
                        std::from_chars(value.data(), value.data() + value.size(), parsedLen);
                    if (ec != std::errc{} || ptr != value.data() + value.size()) {
                        writeResponse(
                            makeErrorResponse(400, "Bad Request", "invalid_content_length"), false);
                        return;
                    }
                    contentLength = parsedLen;
                }
                request_.headers[lowerName] = value;
                pos = nextCrlf + 2;
            }

            if (contentLength > maxBodyBytes_) {
                writeResponse(makeErrorResponse(413, "Payload Too Large", "request_body_too_large"),
                              false);
                return;
            }

            expectedBodyBytes_ = contentLength;
            if (expectedBodyBytes_ == 0) {
                dispatch();
                return;
            }

            // Authenticate headers BEFORE allocating the request body buffer so unauthenticated
            // clients cannot trigger large pre-auth memory allocations.
            if (auto authErr = service_->authenticateRequestHeaders(request_)) {
                const bool isHead = (asciiToLowerCopy(request_.method) == "head");
                writeResponse(std::move(*authErr), isHead);
                return;
            }

            try {
                request_.body.resize(expectedBodyBytes_);
            } catch (const std::bad_alloc&) {
                writeResponse(makeErrorResponse(503, "Service Unavailable", "out_of_memory"),
                              false);
                return;
            }
            const std::size_t buffered = std::min(buffer_.size(), expectedBodyBytes_);
            if (buffered > 0) {
                const auto copied = boost::asio::buffer_copy(
                    boost::asio::buffer(request_.body.data(), buffered), buffer_.data(), buffered);
                buffer_.consume(copied);
            }
            if (buffered >= expectedBodyBytes_) {
                dispatch();
                return;
            }

            const std::size_t remaining = expectedBodyBytes_ - buffered;
            auto self = shared_from_this();
            boost::asio::async_read(
                socket_, boost::asio::buffer(request_.body.data() + buffered, remaining),
                boost::asio::transfer_exactly(remaining),
                [self](const boost::system::error_code& ec, std::size_t /*bytesTransferred*/) {
                    if (ec) {
                        self->closeQuietly();
                        return;
                    }
                    self->dispatch();
                });
        }

        void dispatch() {
            const bool isHead = (asciiToLowerCopy(request_.method) == "head");
            MailboxHttpResponse resp = service_->handleRequest(request_);
            writeResponse(std::move(resp), isHead);
        }

        void writeResponse(MailboxHttpResponse resp, bool isHead) {
            const bool suppressBody = isHead || resp.statusCode == 204 || resp.statusCode == 304;

            std::ostringstream oss;
            oss << "HTTP/1.1 " << resp.statusCode << ' ' << resp.reasonPhrase << "\r\n";

            bool hasContentLength = false;
            for (const auto& [k, v] : resp.headers) {
                const auto lower = asciiToLowerCopy(k);
                if (lower == "connection") {
                    continue;
                }
                if (lower == "content-length") {
                    hasContentLength = true;
                }
                oss << k << ": " << v << "\r\n";
            }
            if (!hasContentLength && resp.statusCode != 204 && resp.statusCode != 304) {
                oss << "Content-Length: " << resp.body.size() << "\r\n";
            }
            oss << "Connection: close\r\n\r\n";

            const std::string headerStr = oss.str();
            outbound_.clear();
            outbound_.reserve(headerStr.size() + (suppressBody ? 0 : resp.body.size()));
            outbound_.insert(outbound_.end(), headerStr.begin(), headerStr.end());
            if (!suppressBody && !resp.body.empty()) {
                const auto* raw = reinterpret_cast<const char*>(resp.body.data());
                outbound_.insert(outbound_.end(), raw, raw + resp.body.size());
            }

            auto self = shared_from_this();
            boost::asio::async_write(socket_, boost::asio::buffer(outbound_),
                                     [self](const boost::system::error_code& /*ec*/,
                                            std::size_t /*bytes*/) { self->closeQuietly(); });
        }

        void closeQuietly() {
            timer_.cancel();
            boost::system::error_code ignored;
            socket_.shutdown(tcp::socket::shutdown_both, ignored);
            socket_.close(ignored);
        }

        tcp::socket socket_;
        boost::asio::steady_timer timer_;
        std::shared_ptr<MailboxService> service_;
        std::size_t maxHeaderBytes_;
        std::size_t maxBodyBytes_;
        std::uint32_t timeoutSeconds_;
        std::shared_ptr<std::atomic<std::size_t>> activeConnections_;
        boost::asio::streambuf buffer_;
        MailboxHttpRequest request_;
        std::size_t expectedBodyBytes_{0};
        std::string outbound_;
    };

    Impl(std::shared_ptr<MailboxService> service, MailboxHttpServerConfig config)
        : service_(std::move(service)), config_(std::move(config)), acceptor_(ioContext_) {}

    Result<void> start() {
        std::lock_guard<std::mutex> lifecycleLock(lifecycleMutex_);
        if (!service_) {
            return Error{ErrorCode::InvalidState, "mailbox service is null"};
        }
        if (running_.load(std::memory_order_acquire)) {
            return Error{ErrorCode::InvalidState, "mailbox HTTP server is already running"};
        }

        boost::system::error_code ec;
        const auto addr = boost::asio::ip::make_address(config_.bindAddress, ec);
        if (ec) {
            return Error{ErrorCode::InvalidArgument,
                         "invalid bind address: " + config_.bindAddress};
        }

        const tcp::endpoint endpoint(addr, config_.port);
        ioContext_.restart();
        acceptor_.open(endpoint.protocol(), ec);
        if (ec) {
            return Error{ErrorCode::NetworkError, "failed to open acceptor: " + ec.message()};
        }
        acceptor_.set_option(tcp::acceptor::reuse_address(true), ec);
        acceptor_.bind(endpoint, ec);
        if (ec) {
            boost::system::error_code closeEc;
            acceptor_.close(closeEc);
            return Error{ErrorCode::NetworkError, "failed to bind acceptor: " + ec.message()};
        }
        acceptor_.listen(boost::asio::socket_base::max_listen_connections, ec);
        if (ec) {
            boost::system::error_code closeEc;
            acceptor_.close(closeEc);
            return Error{ErrorCode::NetworkError, "failed to listen: " + ec.message()};
        }

        const auto boundEndpoint = acceptor_.local_endpoint(ec);
        if (ec) {
            boost::system::error_code closeEc;
            acceptor_.close(closeEc);
            return Error{ErrorCode::NetworkError,
                         "failed to query bound endpoint: " + ec.message()};
        }
        boundPort_.store(boundEndpoint.port(), std::memory_order_release);
        running_.store(true, std::memory_order_release);

        doAccept();
        ioThread_ = std::thread([this]() { ioContext_.run(); });
        return {};
    }

    void doAccept() {
        acceptor_.async_accept([this](const boost::system::error_code& ec, tcp::socket socket) {
            if (!ec && running_.load(std::memory_order_acquire)) {
                const std::size_t limit =
                    std::max<std::size_t>(config_.maxConcurrentConnections, 1);
                const std::size_t prev =
                    activeConnections_->fetch_add(1, std::memory_order_acq_rel);
                if (prev >= limit) {
                    activeConnections_->fetch_sub(1, std::memory_order_acq_rel);
                    boost::system::error_code ignored;
                    socket.shutdown(tcp::socket::shutdown_both, ignored);
                    socket.close(ignored);
                } else {
                    auto conn = std::make_shared<Connection>(
                        std::move(socket), service_, config_.maxHeaderBytes,
                        config_.maxRequestBodyBytes, config_.connectionTimeoutSeconds,
                        activeConnections_);
                    conn->start();
                }
            }
            if (running_.load(std::memory_order_acquire) && acceptor_.is_open()) {
                doAccept();
            }
        });
    }

    void stop() {
        std::lock_guard<std::mutex> lifecycleLock(lifecycleMutex_);
        if (!running_.exchange(false, std::memory_order_acq_rel)) {
            return;
        }
        if (ioThread_.joinable() && !ioContext_.stopped()) {
            auto closed = std::make_shared<std::promise<void>>();
            auto fut = closed->get_future();
            boost::asio::post(ioContext_, [this, closed]() {
                boost::system::error_code ignored;
                acceptor_.cancel(ignored);
                acceptor_.close(ignored);
                closed->set_value();
            });
            (void)fut.wait_for(std::chrono::seconds(2));
        }
        ioContext_.stop();
        if (ioThread_.joinable()) {
            ioThread_.join();
        }
        boost::system::error_code ignored;
        if (acceptor_.is_open()) {
            acceptor_.close(ignored);
        }
    }

    std::shared_ptr<MailboxService> service_;
    MailboxHttpServerConfig config_;
    boost::asio::io_context ioContext_;
    tcp::acceptor acceptor_;
    std::mutex lifecycleMutex_;
    std::thread ioThread_;
    std::atomic<bool> running_{false};
    std::atomic<std::uint16_t> boundPort_{0};
    std::shared_ptr<std::atomic<std::size_t>> activeConnections_{
        std::make_shared<std::atomic<std::size_t>>(0)};
};

MailboxHttpServer::MailboxHttpServer(std::shared_ptr<MailboxService> service,
                                     MailboxHttpServerConfig config)
    : impl_(std::make_unique<Impl>(std::move(service), std::move(config))) {}

MailboxHttpServer::~MailboxHttpServer() {
    stop();
}

Result<void> MailboxHttpServer::start() {
    return impl_->start();
}

void MailboxHttpServer::stop() {
    if (impl_) {
        impl_->stop();
    }
}

bool MailboxHttpServer::isRunning() const noexcept {
    return impl_ && impl_->running_.load(std::memory_order_acquire);
}

std::uint16_t MailboxHttpServer::port() const noexcept {
    return impl_ ? impl_->boundPort_.load(std::memory_order_acquire) : 0;
}

std::size_t MailboxHttpServer::activeConnections() const noexcept {
    return (impl_ && impl_->activeConnections_)
               ? impl_->activeConnections_->load(std::memory_order_acquire)
               : 0;
}

std::string MailboxHttpServer::baseUrl() const {
    return "http://" + impl_->config_.bindAddress + ":" + std::to_string(port());
}

} // namespace yams::storage
