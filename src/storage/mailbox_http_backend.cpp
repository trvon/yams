// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#include <yams/storage/mailbox_http_backend.h>

#include <yams/common/string_utils.h>
#include <yams/crypto/encoding.h>
#include <yams/crypto/kdf.h>
#include <yams/crypto/openssl_raii.h>

#include <nlohmann/json.hpp>
#include <curl/curl.h>
#include <openssl/crypto.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <limits>
#include <mutex>

namespace yams::storage {
namespace {

Result<std::string> sha256Hex(std::span<const std::byte> data) {
    auto digest = yams::crypto::sha256Raw(std::span<const std::uint8_t>(
        reinterpret_cast<const std::uint8_t*>(data.data()), data.size()));
    if (!digest) {
        return digest.error();
    }
    return yams::crypto::hexEncode(digest.value());
}

Result<std::string> sha256HexStr(std::string_view s) {
    auto digest = yams::crypto::sha256Raw(s);
    if (!digest) {
        return digest.error();
    }
    return yams::crypto::hexEncode(digest.value());
}

Result<std::array<std::uint8_t, 32>> hmacSha256Bytes(std::span<const std::uint8_t> key,
                                                     std::string_view msg) {
    return yams::crypto::hmacSha256(
        key, std::span<const std::uint8_t>(reinterpret_cast<const std::uint8_t*>(msg.data()),
                                           msg.size()));
}

std::string buildCanonicalQuery(std::vector<std::pair<std::string, std::string>> params) {
    std::sort(params.begin(), params.end(), [](const auto& a, const auto& b) {
        return (a.first != b.first) ? (a.first < b.first) : (a.second < b.second);
    });
    std::string out;
    for (std::size_t i = 0; i < params.size(); ++i) {
        if (i > 0) {
            out.push_back('&');
        }
        out += yams::common::percentEncode(params[i].first, true);
        out.push_back('=');
        out += yams::common::percentEncode(params[i].second, true);
    }
    return out;
}

std::string extractHost(std::string_view endpoint) {
    const auto pos = endpoint.find("://");
    const std::size_t start = (pos == std::string_view::npos) ? 0 : pos + 3;
    const auto slash = endpoint.find('/', start);
    return std::string((slash == std::string_view::npos) ? endpoint.substr(start)
                                                         : endpoint.substr(start, slash - start));
}

void utcTimestamps(std::string& amzDate, std::string& dateStamp) {
    const std::time_t now = std::time(nullptr);
    std::tm gmt{};
#if defined(_WIN32)
    gmtime_s(&gmt, &now);
#else
    gmtime_r(&now, &gmt);
#endif
    char ts[20]{};
    char ds[12]{};
    std::strftime(ts, sizeof(ts), "%Y%m%dT%H%M%SZ", &gmt);
    std::strftime(ds, sizeof(ds), "%Y%m%d", &gmt);
    amzDate = ts;
    dateStamp = ds;
}

struct BodyWriteState {
    std::vector<std::byte>* body{nullptr};
    std::size_t maxBytes{64 * 1024 * 1024};
    bool overflowed{false};
};

struct HeaderWriteState {
    std::vector<std::string>* headers{nullptr};
    std::size_t totalBytes{0};
    std::size_t maxBytes{64 * 1024};
    bool overflowed{false};
};

std::size_t writeBodyCb(char* ptr, std::size_t size, std::size_t nmemb, void* userdata) {
    try {
        auto* state = static_cast<BodyWriteState*>(userdata);
        if (!state || !state->body) {
            return 0;
        }
        if (size != 0 && nmemb > std::numeric_limits<std::size_t>::max() / size) {
            state->overflowed = true;
            return 0;
        }
        const std::size_t bytes = size * nmemb;
        if (bytes > state->maxBytes || state->body->size() > state->maxBytes - bytes) {
            state->overflowed = true;
            return 0;
        }
        const auto* raw = reinterpret_cast<const std::byte*>(ptr);
        state->body->insert(state->body->end(), raw, raw + bytes);
        return bytes;
    } catch (...) {
        return 0;
    }
}

std::size_t writeHeaderCb(char* ptr, std::size_t size, std::size_t nmemb, void* userdata) {
    try {
        auto* state = static_cast<HeaderWriteState*>(userdata);
        if (!state || !state->headers) {
            return 0;
        }
        if (size != 0 && nmemb > std::numeric_limits<std::size_t>::max() / size) {
            state->overflowed = true;
            return 0;
        }
        const std::size_t bytes = size * nmemb;
        if (bytes > state->maxBytes || state->totalBytes > state->maxBytes - bytes) {
            state->overflowed = true;
            return 0;
        }
        state->totalBytes += bytes;
        state->headers->emplace_back(ptr, bytes);
        return bytes;
    } catch (...) {
        return 0;
    }
}

int progressCancelCb(void* clientp, curl_off_t, curl_off_t, curl_off_t, curl_off_t) {
    const auto* cancelled = static_cast<const std::atomic<bool>*>(clientp);
    return (cancelled && cancelled->load(std::memory_order_relaxed)) ? 1 : 0;
}

std::string xmlUnescape(std::string_view in) {
    std::string out;
    out.reserve(in.size());
    for (std::size_t i = 0; i < in.size(); ++i) {
        if (in[i] == '&') {
            if (in.substr(i).starts_with("&amp;")) {
                out.push_back('&');
                i += 4;
                continue;
            }
            if (in.substr(i).starts_with("&lt;")) {
                out.push_back('<');
                i += 3;
                continue;
            }
            if (in.substr(i).starts_with("&gt;")) {
                out.push_back('>');
                i += 3;
                continue;
            }
            if (in.substr(i).starts_with("&quot;")) {
                out.push_back('"');
                i += 5;
                continue;
            }
            if (in.substr(i).starts_with("&apos;")) {
                out.push_back('\'');
                i += 5;
                continue;
            }
        }
        out.push_back(in[i]);
    }
    return out;
}

std::vector<std::string> extractXmlTags(std::string_view xml, std::string_view tag) {
    std::vector<std::string> results;
    std::string open = "<" + std::string(tag) + ">";
    std::string close = "</" + std::string(tag) + ">";
    std::size_t pos = 0;
    while ((pos = xml.find(open, pos)) != std::string_view::npos) {
        pos += open.size();
        const auto end = xml.find(close, pos);
        if (end == std::string_view::npos) {
            break;
        }
        results.push_back(xmlUnescape(xml.substr(pos, end - pos)));
        pos = end + close.size();
    }
    return results;
}

std::string parseEtagFromHeaders(const std::vector<std::string>& hdrs) {
    for (const auto& h : hdrs) {
        std::string lower = h;
        std::transform(lower.begin(), lower.end(), lower.begin(),
                       [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
        if (lower.rfind("etag:", 0) == 0) {
            std::string v = h.substr(5);
            v.erase(std::remove_if(v.begin(), v.end(),
                                   [](unsigned char ch) {
                                       return ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' ||
                                              ch == '"';
                                   }),
                    v.end());
            return v;
        }
    }
    return {};
}

struct HttpResponse {
    long status{0};
    std::vector<std::byte> body;
    std::vector<std::string> headers;
    std::string curlError;
    bool cancelled{false};
    bool responseTooLarge{false};
    MailboxHttpBackend::Mode mode{MailboxHttpBackend::Mode::S3SigV4};

    [[nodiscard]] bool ok() const noexcept {
        return curlError.empty() && !cancelled && !responseTooLarge && status >= 200 &&
               status < 300;
    }
};

Error mapHttpFailure(const HttpResponse& res, std::string_view op) {
    if (res.cancelled) {
        return Error{ErrorCode::OperationCancelled, std::string(op) + " cancelled"};
    }
    if (res.responseTooLarge) {
        return Error{ErrorCode::ResourceExhausted,
                     std::string(op) + ": HTTP response exceeded configured size limit"};
    }
    if (!res.curlError.empty()) {
        return Error{ErrorCode::NetworkError, std::string(op) + ": " + res.curlError};
    }
    if (res.status == 404) {
        return Error{ErrorCode::NotFound, std::string(op) + ": HTTP 404"};
    }
    if (res.status == 401 || res.status == 403) {
        return Error{ErrorCode::PermissionDenied,
                     std::string(op) + ": HTTP " + std::to_string(res.status)};
    }
    return Error{ErrorCode::NetworkError, std::string(op) + ": HTTP " + std::to_string(res.status)};
}

Result<ObjectListPage> parseListJson(std::string_view jsonText) {
    auto parsed = nlohmann::json::parse(jsonText.begin(), jsonText.end(), nullptr, false);
    if (parsed.is_discarded() || !parsed.is_object()) {
        return Error{ErrorCode::InvalidData, "malformed JSON list response"};
    }
    if (!parsed.contains("keys") || !parsed["keys"].is_array()) {
        return Error{ErrorCode::InvalidData, "JSON list response missing keys array"};
    }
    ObjectListPage page;
    page.keys.reserve(parsed["keys"].size());
    for (const auto& item : parsed["keys"]) {
        if (!item.is_string()) {
            return Error{ErrorCode::InvalidData, "JSON list response contains non-string key"};
        }
        page.keys.push_back(item.get<std::string>());
    }
    const bool isTruncated = parsed.value("isTruncated", false);
    if (isTruncated) {
        if (parsed.contains("nextCursor") && parsed["nextCursor"].is_string() &&
            !parsed["nextCursor"].get_ref<const std::string&>().empty()) {
            page.nextCursor = parsed["nextCursor"].get<std::string>();
        } else if (parsed.contains("nextContinuationToken") &&
                   parsed["nextContinuationToken"].is_string() &&
                   !parsed["nextContinuationToken"].get_ref<const std::string&>().empty()) {
            page.nextCursor = parsed["nextContinuationToken"].get<std::string>();
        }
    }
    return page;
}

} // namespace

struct MailboxHttpBackend::Impl {
    Config cfg;
    mutable std::mutex mutex;
    CURL* curl{nullptr};
    std::atomic<bool> cancelled{false};
    mutable std::atomic<std::uint64_t> readOperations{0};
    mutable std::atomic<std::uint64_t> writeOperations{0};
    mutable std::atomic<std::uint64_t> failedOperations{0};

    explicit Impl(Config c) : cfg(std::move(c)) {
        normalizeEndpoint();
        curl = curl_easy_init();
    }

    ~Impl() {
        if (curl) {
            curl_easy_cleanup(curl);
            curl = nullptr;
        }
        if (!cfg.secretKey.empty()) {
            OPENSSL_cleanse(cfg.secretKey.data(), cfg.secretKey.size());
        }
    }

    void normalizeEndpoint() {
        while (!cfg.endpoint.empty() && cfg.endpoint.back() == '/') {
            cfg.endpoint.pop_back();
        }
    }

    std::string objectUriLocked(std::string_view key) const {
        if (cfg.mode == Mode::S3SigV4) {
            return "/" + cfg.bucket + "/" + std::string(key);
        }
        return "/" + std::string(key);
    }

    std::string listUriLocked() const {
        return (cfg.mode == Mode::S3SigV4) ? ("/" + cfg.bucket) : "/";
    }

    HttpResponse perform(std::string_view method, std::optional<std::string_view> objectKey,
                         const std::vector<std::pair<std::string, std::string>>& queryParams,
                         std::span<const std::byte> payload, std::string_view contentType,
                         std::string_view ifNoneMatchEtag = {}, bool captureHeaders = false) const {
        HttpResponse res;
        if (cancelled.load(std::memory_order_relaxed)) {
            res.cancelled = true;
            return res;
        }

        std::lock_guard lock(mutex);
        res.mode = cfg.mode;
        if (method == "PUT" || method == "DELETE" || method == "POST") {
            writeOperations.fetch_add(1, std::memory_order_relaxed);
        } else {
            readOperations.fetch_add(1, std::memory_order_relaxed);
        }
        if (!curl) {
            res.curlError = "curl_easy_init failed";
            failedOperations.fetch_add(1, std::memory_order_relaxed);
            return res;
        }
        curl_easy_reset(curl);

        const std::string canonicalUri =
            objectKey.has_value() ? objectUriLocked(*objectKey) : listUriLocked();
        const std::string encodedUri = yams::common::percentEncode(canonicalUri, false);
        const std::string canonicalQuery = buildCanonicalQuery(queryParams);
        std::string url = cfg.endpoint + encodedUri;
        if (!canonicalQuery.empty()) {
            url += "?" + canonicalQuery;
        }

        struct curl_slist* headers = nullptr;
        if (cfg.mode == Mode::BearerHttp) {
            if (!cfg.secretKey.empty()) {
                const std::string auth = "Authorization: Bearer " + cfg.secretKey;
                headers = curl_slist_append(headers, auth.c_str());
            }
            if (!ifNoneMatchEtag.empty()) {
                const std::string inm = "If-None-Match: \"" + std::string(ifNoneMatchEtag) + "\"";
                headers = curl_slist_append(headers, inm.c_str());
            }
        } else {
            std::string amzDate;
            std::string dateStamp;
            utcTimestamps(amzDate, dateStamp);
            const std::string host = extractHost(cfg.endpoint);
            auto signedReqRes = MailboxHttpBackend::signSigV4Request(
                method, canonicalUri, queryParams, host, payload, cfg.region, cfg.accessKey,
                cfg.secretKey, amzDate, dateStamp);
            if (!signedReqRes) {
                res.curlError = "SigV4 signing failed: " + signedReqRes.error().message;
                failedOperations.fetch_add(1, std::memory_order_relaxed);
                return res;
            }
            const auto& signedReq = signedReqRes.value();

            headers = curl_slist_append(headers, ("Host: " + signedReq.host).c_str());
            headers = curl_slist_append(headers, ("x-amz-date: " + amzDate).c_str());
            headers = curl_slist_append(headers,
                                        ("x-amz-content-sha256: " + signedReq.payloadHash).c_str());
            headers = curl_slist_append(headers, signedReq.authorizationHeader.c_str());
            if (!ifNoneMatchEtag.empty()) {
                const std::string inm = "If-None-Match: \"" + std::string(ifNoneMatchEtag) + "\"";
                headers = curl_slist_append(headers, inm.c_str());
            }
        }

        if (!contentType.empty()) {
            headers =
                curl_slist_append(headers, ("Content-Type: " + std::string(contentType)).c_str());
        }
        headers = curl_slist_append(headers, "Expect:");

        BodyWriteState bodyState{&res.body, cfg.maxResponseBodyBytes, false};
        HeaderWriteState headerState{&res.headers, 0, cfg.maxResponseHeaderBytes, false};

        curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
        curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
        curl_easy_setopt(curl, CURLOPT_TIMEOUT_MS, cfg.timeoutMs);
        curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, writeBodyCb);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, &bodyState);
        curl_easy_setopt(curl, CURLOPT_NOPROGRESS, 0L);
        curl_easy_setopt(curl, CURLOPT_XFERINFOFUNCTION, progressCancelCb);
        curl_easy_setopt(curl, CURLOPT_XFERINFODATA, const_cast<std::atomic<bool>*>(&cancelled));

        if (captureHeaders) {
            curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, writeHeaderCb);
            curl_easy_setopt(curl, CURLOPT_HEADERDATA, &headerState);
        }

        if (method == "PUT") {
            curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, "PUT");
            curl_easy_setopt(curl, CURLOPT_POSTFIELDS,
                             payload.empty() ? "" : reinterpret_cast<const char*>(payload.data()));
            curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE_LARGE,
                             static_cast<curl_off_t>(payload.size()));
        } else if (method == "HEAD") {
            curl_easy_setopt(curl, CURLOPT_NOBODY, 1L);
        } else if (method == "DELETE") {
            curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, "DELETE");
        }

        const CURLcode rc = curl_easy_perform(curl);
        curl_slist_free_all(headers);

        if (bodyState.overflowed || headerState.overflowed) {
            res.responseTooLarge = true;
            failedOperations.fetch_add(1, std::memory_order_relaxed);
            return res;
        }
        if (rc == CURLE_ABORTED_BY_CALLBACK || cancelled.load(std::memory_order_relaxed)) {
            res.cancelled = true;
            failedOperations.fetch_add(1, std::memory_order_relaxed);
            return res;
        }
        if (rc != CURLE_OK) {
            res.curlError = curl_easy_strerror(rc);
            failedOperations.fetch_add(1, std::memory_order_relaxed);
            return res;
        }
        curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &res.status);
        if (res.status < 200 || res.status >= 400) {
            failedOperations.fetch_add(1, std::memory_order_relaxed);
        }
        return res;
    }
};

MailboxHttpBackend::MailboxHttpBackend() : impl_(std::make_unique<Impl>(Config{})) {}

MailboxHttpBackend::MailboxHttpBackend(Config config)
    : impl_(std::make_unique<Impl>(std::move(config))) {}

MailboxHttpBackend::~MailboxHttpBackend() = default;

Result<MailboxHttpBackend::SigV4SignedRequest> MailboxHttpBackend::signSigV4Request(
    std::string_view method, std::string_view canonicalUri,
    std::vector<std::pair<std::string, std::string>> queryParams, std::string_view host,
    std::span<const std::byte> payload, std::string_view region, std::string_view accessKey,
    std::string_view secretKey, std::string_view amzDate, std::string_view dateStamp) {
    SigV4SignedRequest out;
    out.host = std::string(host);
    out.canonicalUri = yams::common::percentEncode(canonicalUri, false);
    out.canonicalQuery = buildCanonicalQuery(std::move(queryParams));
    auto payloadHashRes = sha256Hex(payload);
    if (!payloadHashRes) {
        return payloadHashRes.error();
    }
    out.payloadHash = std::move(payloadHashRes.value());

    const std::string canonicalHeaders = "host:" + out.host + "\n" +
                                         "x-amz-content-sha256:" + out.payloadHash + "\n" +
                                         "x-amz-date:" + std::string(amzDate) + "\n";
    static constexpr std::string_view kSignedHeaders = "host;x-amz-content-sha256;x-amz-date";

    out.canonicalRequest = std::string(method) + "\n" + out.canonicalUri + "\n" +
                           out.canonicalQuery + "\n" + canonicalHeaders + "\n" +
                           std::string(kSignedHeaders) + "\n" + out.payloadHash;

    auto canonicalRequestHashRes = sha256HexStr(out.canonicalRequest);
    if (!canonicalRequestHashRes) {
        return canonicalRequestHashRes.error();
    }
    const std::string scope =
        std::string(dateStamp) + "/" + std::string(region) + "/s3/aws4_request";
    out.stringToSign = "AWS4-HMAC-SHA256\n" + std::string(amzDate) + "\n" + scope + "\n" +
                       canonicalRequestHashRes.value();

    std::string kSecret = "AWS4" + std::string(secretKey);
    yams::crypto::ScopedCleanse secretGuard(kSecret);
    auto kDateRes =
        hmacSha256Bytes(std::span<const std::uint8_t>(
                            reinterpret_cast<const std::uint8_t*>(kSecret.data()), kSecret.size()),
                        dateStamp);
    if (!kDateRes) {
        return kDateRes.error();
    }
    auto kDate = kDateRes.value();
    yams::crypto::ScopedCleanse dateGuard(kDate);

    auto kRegionRes = hmacSha256Bytes(kDate, region);
    if (!kRegionRes) {
        return kRegionRes.error();
    }
    auto kRegion = kRegionRes.value();
    yams::crypto::ScopedCleanse regionGuard(kRegion);

    auto kServiceRes = hmacSha256Bytes(kRegion, "s3");
    if (!kServiceRes) {
        return kServiceRes.error();
    }
    auto kService = kServiceRes.value();
    yams::crypto::ScopedCleanse serviceGuard(kService);

    auto kSigningRes = hmacSha256Bytes(kService, "aws4_request");
    if (!kSigningRes) {
        return kSigningRes.error();
    }
    auto kSigning = kSigningRes.value();
    yams::crypto::ScopedCleanse signingGuard(kSigning);

    auto sigRawRes = hmacSha256Bytes(kSigning, out.stringToSign);
    if (!sigRawRes) {
        return sigRawRes.error();
    }

    out.signature = yams::crypto::hexEncode(sigRawRes.value());
    out.authorizationHeader =
        "Authorization: AWS4-HMAC-SHA256 Credential=" + std::string(accessKey) + "/" + scope +
        ", SignedHeaders=" + std::string(kSignedHeaders) + ", Signature=" + out.signature;
    return out;
}

Result<ObjectListPage> MailboxHttpBackend::parseListObjectsV2Xml(std::string_view xml) {
    if (xml.find("<ListBucketResult") == std::string_view::npos) {
        return Error{ErrorCode::InvalidData, "malformed ListObjectsV2 XML response"};
    }
    ObjectListPage page;
    page.keys = extractXmlTags(xml, "Key");
    const auto trunc = extractXmlTags(xml, "IsTruncated");
    const bool isTruncated = (!trunc.empty() && trunc[0] == "true");
    if (isTruncated) {
        const auto next = extractXmlTags(xml, "NextContinuationToken");
        if (!next.empty() && !next[0].empty()) {
            page.nextCursor = next[0];
        }
    }
    return page;
}

Result<void> MailboxHttpBackend::initialize(const BackendConfig& config) {
    std::lock_guard lock(impl_->mutex);
    if (!config.url.empty()) {
        impl_->cfg.endpoint = config.url;
        impl_->normalizeEndpoint();
    }
    if (!config.region.empty()) {
        impl_->cfg.region = config.region;
    }
    if (config.requestTimeout > 0) {
        impl_->cfg.timeoutMs = static_cast<long>(config.requestTimeout * 1000);
    }
    if (auto it = config.credentials.find("bucket"); it != config.credentials.end()) {
        impl_->cfg.bucket = it->second;
    }
    if (auto it = config.credentials.find("access_key"); it != config.credentials.end()) {
        impl_->cfg.accessKey = it->second;
    }
    if (auto it = config.credentials.find("secret_key"); it != config.credentials.end()) {
        impl_->cfg.secretKey = it->second;
        impl_->cfg.mode = Mode::S3SigV4;
    }
    if (auto it = config.credentials.find("bearer_token"); it != config.credentials.end()) {
        impl_->cfg.secretKey = it->second;
        impl_->cfg.mode = Mode::BearerHttp;
    }
    if (impl_->cfg.endpoint.empty()) {
        return Error{ErrorCode::InvalidArgument, "mailbox HTTP backend requires an endpoint URL"};
    }
    return {};
}

Result<void> MailboxHttpBackend::store(std::string_view key, std::span<const std::byte> data) {
    auto res = impl_->perform("PUT", key, {}, data, "application/octet-stream");
    if (!res.ok()) {
        return mapHttpFailure(res, "PUT " + std::string(key));
    }
    return {};
}

Result<std::vector<std::byte>> MailboxHttpBackend::retrieve(std::string_view key) const {
    auto res = impl_->perform("GET", key, {}, {}, {});
    if (!res.ok()) {
        return mapHttpFailure(res, "GET " + std::string(key));
    }
    return std::move(res.body);
}

Result<MailboxHttpBackend::ConditionalRetrieveResult>
MailboxHttpBackend::retrieveIfModified(std::string_view key,
                                       std::string_view ifNoneMatchEtag) const {
    auto res = impl_->perform("GET", key, {}, {}, {}, ifNoneMatchEtag, true);
    if (res.status == 304) {
        ConditionalRetrieveResult out;
        out.notModified = true;
        out.etag = parseEtagFromHeaders(res.headers);
        if (out.etag.empty()) {
            out.etag = std::string(ifNoneMatchEtag);
        }
        return out;
    }
    if (!res.ok()) {
        return mapHttpFailure(res, "GET " + std::string(key));
    }
    ConditionalRetrieveResult out;
    out.notModified = false;
    out.data = std::move(res.body);
    out.etag = parseEtagFromHeaders(res.headers);
    return out;
}

Result<MailboxHttpBackend::ObjectHead> MailboxHttpBackend::headObject(std::string_view key) const {
    auto res = impl_->perform("HEAD", key, {}, {}, {}, {}, true);
    if (res.cancelled || res.responseTooLarge || !res.curlError.empty()) {
        return mapHttpFailure(res, "HEAD " + std::string(key));
    }
    if (res.status == 404) {
        return ObjectHead{false, 0, {}};
    }
    if (!res.ok()) {
        return mapHttpFailure(res, "HEAD " + std::string(key));
    }
    ObjectHead head{true, 0, parseEtagFromHeaders(res.headers)};
    for (const auto& h : res.headers) {
        std::string lower = h;
        std::transform(lower.begin(), lower.end(), lower.begin(),
                       [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
        if (lower.rfind("content-length:", 0) == 0) {
            head.contentLength = std::strtoull(h.c_str() + 15, nullptr, 10);
            break;
        }
    }
    return head;
}

Result<bool> MailboxHttpBackend::exists(std::string_view key) const {
    auto head = headObject(key);
    if (!head) {
        return head.error();
    }
    return head.value().exists;
}

Result<void> MailboxHttpBackend::remove(std::string_view key) {
    auto res = impl_->perform("DELETE", key, {}, {}, {});
    if (res.status == 404) {
        return {};
    }
    if (!res.ok()) {
        return mapHttpFailure(res, "DELETE " + std::string(key));
    }
    return {};
}

Result<ObjectListPage> MailboxHttpBackend::listPage(std::string_view prefix,
                                                    std::optional<std::string_view> cursor,
                                                    std::size_t limit) const {
    if (limit == 0) {
        return Error{ErrorCode::InvalidArgument, "listPage limit must be greater than zero"};
    }
    const std::size_t boundedLimit = std::clamp<std::size_t>(limit, 1, 1000);
    std::vector<std::pair<std::string, std::string>> query = {
        {"list-type", "2"},
        {"max-keys", std::to_string(boundedLimit)},
    };
    if (!prefix.empty()) {
        query.emplace_back("prefix", std::string(prefix));
    }
    if (cursor && !cursor->empty()) {
        query.emplace_back("continuation-token", std::string(*cursor));
    }

    auto res = impl_->perform("GET", std::nullopt, query, {}, {});
    if (!res.ok()) {
        return mapHttpFailure(res, "LIST " + std::string(prefix));
    }
    const std::string_view body(reinterpret_cast<const char*>(res.body.data()), res.body.size());
    if (res.mode == Mode::BearerHttp) {
        const auto firstNonSpace = body.find_first_not_of(" \t\r\n");
        if (firstNonSpace != std::string_view::npos && body[firstNonSpace] == '<') {
            return parseListObjectsV2Xml(body);
        }
        return parseListJson(body);
    }
    return parseListObjectsV2Xml(body);
}

Result<std::vector<std::string>> MailboxHttpBackend::list(std::string_view prefix) const {
    std::vector<std::string> allKeys;
    std::optional<std::string> cursor;
    do {
        auto page = listPage(
            prefix, cursor ? std::optional<std::string_view>{*cursor} : std::nullopt, 1000);
        if (!page) {
            return page.error();
        }
        for (auto& k : page.value().keys) {
            allKeys.push_back(std::move(k));
        }
        cursor = std::move(page.value().nextCursor);
    } while (cursor.has_value());
    return allKeys;
}

Result<::yams::StorageStats> MailboxHttpBackend::getStats() const {
    auto keys = list("");
    if (!keys) {
        return keys.error();
    }
    ::yams::StorageStats stats{};
    stats.totalObjects = keys.value().size();
    stats.readOperations = impl_->readOperations.load(std::memory_order_relaxed);
    stats.writeOperations = impl_->writeOperations.load(std::memory_order_relaxed);
    return stats;
}

std::future<Result<void>> MailboxHttpBackend::storeAsync(std::string_view key,
                                                         std::span<const std::byte> data) {
    std::string keyCopy(key);
    std::vector<std::byte> dataCopy(data.begin(), data.end());
    return std::async(
        std::launch::async,
        [this, k = std::move(keyCopy), d = std::move(dataCopy)]() mutable { return store(k, d); });
}

std::future<Result<std::vector<std::byte>>>
MailboxHttpBackend::retrieveAsync(std::string_view key) const {
    std::string keyCopy(key);
    return std::async(std::launch::async, [this, k = std::move(keyCopy)]() { return retrieve(k); });
}

std::string MailboxHttpBackend::getType() const {
    std::lock_guard lock(impl_->mutex);
    return impl_->cfg.mode == Mode::S3SigV4 ? "mailbox-s3" : "mailbox-http";
}

void MailboxHttpBackend::requestCancel() noexcept {
    impl_->cancelled.store(true, std::memory_order_relaxed);
}

void MailboxHttpBackend::resetCancel() noexcept {
    impl_->cancelled.store(false, std::memory_order_relaxed);
}

} // namespace yams::storage
