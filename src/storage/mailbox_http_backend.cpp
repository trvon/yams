// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#include <yams/storage/mailbox_http_backend.h>

#include <curl/curl.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <mutex>

namespace yams::storage {
namespace {

std::string toHex(const unsigned char* data, std::size_t len) {
    static constexpr char kHex[] = "0123456789abcdef";
    std::string out(len * 2, '\0');
    for (std::size_t i = 0; i < len; ++i) {
        out[2 * i] = kHex[(data[i] >> 4) & 0x0fu];
        out[2 * i + 1] = kHex[data[i] & 0x0fu];
    }
    return out;
}

std::string sha256Hex(std::span<const std::byte> data) {
    std::array<unsigned char, 32> digest{};
    unsigned int len = 0;
    EVP_Digest(data.data(), data.size(), digest.data(), &len, EVP_sha256(), nullptr);
    return toHex(digest.data(), len);
}

std::string sha256HexStr(std::string_view s) {
    return sha256Hex({reinterpret_cast<const std::byte*>(s.data()), s.size()});
}

std::array<unsigned char, 32> hmacSha256(const unsigned char* key, std::size_t keyLen,
                                         std::string_view msg) {
    std::array<unsigned char, 32> out{};
    unsigned int outLen = 0;
    HMAC(EVP_sha256(), key, static_cast<int>(keyLen),
         reinterpret_cast<const unsigned char*>(msg.data()), msg.size(), out.data(), &outLen);
    return out;
}

std::string uriEncode(std::string_view s, bool encodeSlash) {
    std::string out;
    out.reserve(s.size() * 3 / 2);
    for (unsigned char c : s) {
        const bool unreserved =
            (std::isalnum(c) != 0) || c == '-' || c == '_' || c == '.' || c == '~';
        if (unreserved || (!encodeSlash && c == '/')) {
            out.push_back(static_cast<char>(c));
        } else {
            char buf[4]{};
            std::snprintf(buf, sizeof(buf), "%%%02X", c);
            out.append(buf, 3);
        }
    }
    return out;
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
        out += uriEncode(params[i].first, true);
        out.push_back('=');
        out += uriEncode(params[i].second, true);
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

std::size_t writeBodyCb(char* ptr, std::size_t size, std::size_t nmemb, void* userdata) {
    const std::size_t bytes = size * nmemb;
    auto* buf = static_cast<std::vector<std::byte>*>(userdata);
    const auto* raw = reinterpret_cast<const std::byte*>(ptr);
    buf->insert(buf->end(), raw, raw + bytes);
    return bytes;
}

std::size_t writeHeaderCb(char* ptr, std::size_t size, std::size_t nmemb, void* userdata) {
    const std::size_t bytes = size * nmemb;
    auto* hdrs = static_cast<std::vector<std::string>*>(userdata);
    if (hdrs) {
        hdrs->emplace_back(ptr, bytes);
    }
    return bytes;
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

    [[nodiscard]] bool ok() const noexcept {
        return curlError.empty() && !cancelled && status >= 200 && status < 300;
    }
};

Error mapHttpFailure(const HttpResponse& res, std::string_view op) {
    if (res.cancelled) {
        return Error{ErrorCode::OperationCancelled, std::string(op) + " cancelled"};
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

    std::string objectUri(std::string_view key) const {
        if (cfg.mode == Mode::S3SigV4) {
            return "/" + cfg.bucket + "/" + std::string(key);
        }
        return "/" + std::string(key);
    }

    std::string listUri() const { return (cfg.mode == Mode::S3SigV4) ? ("/" + cfg.bucket) : "/"; }

    HttpResponse perform(std::string_view method, std::string_view canonicalUri,
                         const std::vector<std::pair<std::string, std::string>>& queryParams,
                         std::span<const std::byte> payload, std::string_view contentType,
                         std::string_view ifNoneMatchEtag = {}, bool captureHeaders = false) const {
        HttpResponse res;
        if (cancelled.load(std::memory_order_relaxed)) {
            res.cancelled = true;
            return res;
        }

        std::lock_guard lock(mutex);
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

        const std::string encodedUri = uriEncode(canonicalUri, false);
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
            const auto signedReq = MailboxHttpBackend::signSigV4Request(
                method, canonicalUri, queryParams, host, payload, cfg.region, cfg.accessKey,
                cfg.secretKey, amzDate, dateStamp);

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

        curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
        curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
        curl_easy_setopt(curl, CURLOPT_TIMEOUT_MS, cfg.timeoutMs);
        curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, writeBodyCb);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, &res.body);
        curl_easy_setopt(curl, CURLOPT_NOPROGRESS, 0L);
        curl_easy_setopt(curl, CURLOPT_XFERINFOFUNCTION, progressCancelCb);
        curl_easy_setopt(curl, CURLOPT_XFERINFODATA, const_cast<std::atomic<bool>*>(&cancelled));

        if (captureHeaders) {
            curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, writeHeaderCb);
            curl_easy_setopt(curl, CURLOPT_HEADERDATA, &res.headers);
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

MailboxHttpBackend::SigV4SignedRequest MailboxHttpBackend::signSigV4Request(
    std::string_view method, std::string_view canonicalUri,
    std::vector<std::pair<std::string, std::string>> queryParams, std::string_view host,
    std::span<const std::byte> payload, std::string_view region, std::string_view accessKey,
    std::string_view secretKey, std::string_view amzDate, std::string_view dateStamp) {
    SigV4SignedRequest out;
    out.host = std::string(host);
    out.canonicalUri = uriEncode(canonicalUri, false);
    out.canonicalQuery = buildCanonicalQuery(std::move(queryParams));
    out.payloadHash = sha256Hex(payload);

    const std::string canonicalHeaders = "host:" + out.host + "\n" +
                                         "x-amz-content-sha256:" + out.payloadHash + "\n" +
                                         "x-amz-date:" + std::string(amzDate) + "\n";
    static constexpr std::string_view kSignedHeaders = "host;x-amz-content-sha256;x-amz-date";

    out.canonicalRequest = std::string(method) + "\n" + out.canonicalUri + "\n" +
                           out.canonicalQuery + "\n" + canonicalHeaders + "\n" +
                           std::string(kSignedHeaders) + "\n" + out.payloadHash;

    const std::string scope =
        std::string(dateStamp) + "/" + std::string(region) + "/s3/aws4_request";
    out.stringToSign = "AWS4-HMAC-SHA256\n" + std::string(amzDate) + "\n" + scope + "\n" +
                       sha256HexStr(out.canonicalRequest);

    std::string kSecret = "AWS4" + std::string(secretKey);
    auto kDate = hmacSha256(reinterpret_cast<const unsigned char*>(kSecret.data()), kSecret.size(),
                            dateStamp);
    auto kRegion = hmacSha256(kDate.data(), kDate.size(), region);
    auto kService = hmacSha256(kRegion.data(), kRegion.size(), "s3");
    auto kSigning = hmacSha256(kService.data(), kService.size(), "aws4_request");
    auto sigRaw = hmacSha256(kSigning.data(), kSigning.size(), out.stringToSign);

    OPENSSL_cleanse(kSecret.data(), kSecret.size());
    OPENSSL_cleanse(kDate.data(), kDate.size());
    OPENSSL_cleanse(kRegion.data(), kRegion.size());
    OPENSSL_cleanse(kService.data(), kService.size());
    OPENSSL_cleanse(kSigning.data(), kSigning.size());

    out.signature = toHex(sigRaw.data(), sigRaw.size());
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
    auto res = impl_->perform("PUT", impl_->objectUri(key), {}, data, "application/octet-stream");
    if (!res.ok()) {
        return mapHttpFailure(res, "PUT " + std::string(key));
    }
    return {};
}

Result<std::vector<std::byte>> MailboxHttpBackend::retrieve(std::string_view key) const {
    auto res = impl_->perform("GET", impl_->objectUri(key), {}, {}, {});
    if (!res.ok()) {
        return mapHttpFailure(res, "GET " + std::string(key));
    }
    return std::move(res.body);
}

Result<MailboxHttpBackend::ConditionalRetrieveResult>
MailboxHttpBackend::retrieveIfModified(std::string_view key,
                                       std::string_view ifNoneMatchEtag) const {
    auto res = impl_->perform("GET", impl_->objectUri(key), {}, {}, {}, ifNoneMatchEtag, true);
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
    auto res = impl_->perform("HEAD", impl_->objectUri(key), {}, {}, {}, {}, true);
    if (res.cancelled || !res.curlError.empty()) {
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
    auto res = impl_->perform("DELETE", impl_->objectUri(key), {}, {}, {});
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

    auto res = impl_->perform("GET", impl_->listUri(), query, {}, {});
    if (!res.ok()) {
        return mapHttpFailure(res, "LIST " + std::string(prefix));
    }
    const std::string_view xml(reinterpret_cast<const char*>(res.body.data()), res.body.size());
    return parseListObjectsV2Xml(xml);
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
    return impl_->cfg.mode == Mode::S3SigV4 ? "mailbox-s3" : "mailbox-http";
}

void MailboxHttpBackend::requestCancel() noexcept {
    impl_->cancelled.store(true, std::memory_order_relaxed);
}

void MailboxHttpBackend::resetCancel() noexcept {
    impl_->cancelled.store(false, std::memory_order_relaxed);
}

} // namespace yams::storage
