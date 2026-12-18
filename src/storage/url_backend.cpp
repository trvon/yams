#define NOMINMAX
#include <yams/common/string_utils.h>
#include <yams/storage/storage_backend.h>
#include <yams/storage/storage_engine.h>

#include <spdlog/spdlog.h>
#include <curl/curl.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <limits>
#include <list>
#include <mutex>
#include <optional>
#include <random>
#include <regex>
#include <sstream>
#include <thread>
#include <unordered_map>

namespace yams::storage {

namespace {
constexpr long HTTP_NOT_FOUND = 404;
constexpr long HTTP_REQUEST_TIMEOUT = 408;
constexpr long HTTP_TOO_MANY_REQUESTS = 429;
constexpr long HTTP_SUCCESS_LO = 200;
constexpr long HTTP_SUCCESS_HI = 299; // inclusive upper bound
constexpr long HTTP_SERVER_ERROR_LO = 500;

auto isHttpSuccess(long statusCode) noexcept -> bool {
    return statusCode >= HTTP_SUCCESS_LO && statusCode <= HTTP_SUCCESS_HI;
}

auto isRetryableHttpStatus(long statusCode) noexcept -> bool {
    return statusCode == HTTP_REQUEST_TIMEOUT || statusCode == HTTP_TOO_MANY_REQUESTS ||
           statusCode >= HTTP_SERVER_ERROR_LO;
}

auto parseHttpStatusFromError(std::string_view message) -> std::optional<long> {
    constexpr std::string_view prefix = "HTTP error: ";
    const auto pos = message.find(prefix);
    if (pos == std::string_view::npos) {
        return std::nullopt;
    }

    long status = 0;
    for (size_t i = pos + prefix.size(); i < message.size(); ++i) {
        const char ch = message[i];
        if (ch < '0' || ch > '9') {
            break;
        }
        status = status * 10 + (ch - '0');
    }
    return status == 0 ? std::nullopt : std::optional<long>{status};
}
} // namespace

// LRU cache for remote reads
class LRUCache {
public:
    struct CacheEntry {
        std::vector<std::byte> data;
        std::chrono::steady_clock::time_point timestamp;
        size_t size{0};
    };

    // NOLINTNEXTLINE(bugprone-easily-swappable-parameters)
    explicit LRUCache(size_t maxSize, size_t ttlSeconds) : maxSize_(maxSize), ttl_(ttlSeconds) {}

    auto get(const std::string& key) -> std::optional<std::vector<std::byte>> {
        std::lock_guard<std::mutex> lock(mutex_);

        auto iter = cache_.find(key);
        if (iter == cache_.end()) {
            return std::nullopt;
        }

        // Check TTL
        auto now = std::chrono::steady_clock::now();
        auto age = std::chrono::duration_cast<std::chrono::seconds>(now - iter->second.timestamp);
        if (age.count() > static_cast<long>(ttl_)) {
            currentSize_ -= iter->second.size;
            accessOrder_.remove(key);
            cache_.erase(iter);
            return std::nullopt;
        }

        // Move to front (most recently used)
        accessOrder_.remove(key);
        accessOrder_.push_front(key);

        return iter->second.data;
    }

    void put(const std::string& key, const std::vector<std::byte>& data) {
        std::lock_guard<std::mutex> lock(mutex_);

        // Remove existing entry if present
        auto iter = cache_.find(key);
        if (iter != cache_.end()) {
            currentSize_ -= iter->second.size;
            accessOrder_.remove(key);
            cache_.erase(iter);
        }

        if (maxSize_ == 0 || data.size() > maxSize_) {
            return;
        }

        // Evict LRU entries if needed
        while (currentSize_ + data.size() > maxSize_ && !accessOrder_.empty()) {
            const auto& lruKey = accessOrder_.back();
            auto lruIt = cache_.find(lruKey);
            if (lruIt != cache_.end()) {
                currentSize_ -= lruIt->second.size;
                cache_.erase(lruIt);
            }
            accessOrder_.pop_back();
        }

        // Add new entry
        cache_[key] = CacheEntry{
            .data = data, .timestamp = std::chrono::steady_clock::now(), .size = data.size()};
        currentSize_ += data.size();
        accessOrder_.push_front(key);
    }

    void erase(const std::string& key) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto iter = cache_.find(key);
        if (iter != cache_.end()) {
            currentSize_ -= iter->second.size;
            accessOrder_.remove(key);
            cache_.erase(iter);
        }
    }

    void clear() {
        std::lock_guard<std::mutex> lock(mutex_);
        cache_.clear();
        accessOrder_.clear();
        currentSize_ = 0;
    }

private:
    std::unordered_map<std::string, CacheEntry> cache_;
    std::list<std::string> accessOrder_;
    size_t maxSize_;
    size_t ttl_;
    size_t currentSize_{0};
    mutable std::mutex mutex_;
};

constexpr size_t kMaxHttpResponseBytes = 256ULL * 1024ULL * 1024ULL;
constexpr size_t kMaxHttpHeaders = 1024;
constexpr size_t kMaxHttpHeaderLineBytes = 64ULL * 1024ULL;

struct ResponseBuffer {
    std::vector<uint8_t> data;
    size_t maxBytes{kMaxHttpResponseBytes};
    bool overflowed{false};
};

struct CurlSlistGuard {
    curl_slist* list{nullptr};
    CurlSlistGuard() = default;
    CurlSlistGuard(const CurlSlistGuard&) = delete;
    CurlSlistGuard& operator=(const CurlSlistGuard&) = delete;
    ~CurlSlistGuard() {
        if (list != nullptr) {
            curl_slist_free_all(list);
        }
    }
};

// Write callback for libcurl
static auto writeCallback(void* contents, size_t size, size_t nmemb, void* userp) -> size_t {
    if (userp == nullptr) {
        return 0;
    }
    auto* buf = static_cast<ResponseBuffer*>(userp);
    if (nmemb != 0 && size > std::numeric_limits<size_t>::max() / nmemb) {
        buf->overflowed = true;
        return 0;
    }
    const size_t totalSize = size * nmemb;
    if (totalSize == 0) {
        return 0;
    }
    if (contents == nullptr || totalSize > buf->maxBytes - buf->data.size()) {
        buf->overflowed = true;
        return 0;
    }
    try {
        auto* bytes = static_cast<uint8_t*>(contents);
        buf->data.insert(buf->data.end(), bytes, bytes + totalSize);
        return totalSize;
    } catch (...) {
        buf->overflowed = true;
        return 0;
    }
}

// Read callback for libcurl uploads
struct ReadData {
    const std::byte* data;
    size_t size;
    size_t offset;
};

static auto readCallback(void* buffer, size_t size, size_t nmemb, void* userp) -> size_t {
    auto* readData = static_cast<ReadData*>(userp);
    size_t bufferSize = size * nmemb;
    std::span<const std::byte> src(readData->data, readData->size);
    auto remainingSpan = src.subspan(readData->offset);
    size_t toRead = std::min(bufferSize, remainingSpan.size());

    if (toRead > 0) {
        std::memcpy(buffer, remainingSpan.data(), toRead);
        readData->offset += toRead;
    }

    return toRead;
}

class URLBackend::Impl {
public:
    std::atomic<bool> healthy{true};
    std::atomic<uint64_t> errorCount{0};

    // Retry helpers
    static auto isRetryable(const Error& err) -> bool {
        if (err.code != ErrorCode::NetworkError) {
            return false;
        }
        auto statusCode = parseHttpStatusFromError(err.message);
        return !statusCode || isRetryableHttpStatus(*statusCode);
    }

    void backoff(int attempt) const {
        const unsigned shift = static_cast<unsigned>(std::clamp(attempt, 0, 30));
        const uint64_t multiplier = 1ULL << shift;
        const uint64_t baseMs =
            config.baseRetryMs > 0 ? static_cast<uint64_t>(config.baseRetryMs) : 0ULL;
        uint64_t delay = (baseMs > 60000ULL / multiplier) ? 60000ULL : baseMs * multiplier;
        if (config.jitterMs > 0) {
            static thread_local std::mt19937 rng{std::random_device{}()};
            std::uniform_int_distribution<uint64_t> dist(0, static_cast<uint64_t>(config.jitterMs));
            delay += dist(rng);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(delay));
    }

    struct HeadResult {
        long statusCode{0};
        std::unordered_map<std::string, std::string> headers;
    };

    static auto headerCallback(char* buffer, size_t size, size_t nitems, void* userdata) -> size_t {
        if (nitems != 0 && size > std::numeric_limits<size_t>::max() / nitems) {
            return 0;
        }
        const size_t totalSize = size * nitems;
        if (userdata == nullptr || buffer == nullptr || totalSize == 0) {
            return totalSize;
        }
        if (totalSize > kMaxHttpHeaderLineBytes) {
            return 0;
        }
        try {
            auto* hdrs = static_cast<HeadResult*>(userdata);
            if (hdrs->headers.size() >= kMaxHttpHeaders) {
                return totalSize;
            }
            auto line = std::string(buffer, totalSize);
            auto pos = line.find(':');
            if (pos != std::string::npos) {
                auto name = line.substr(0, pos);
                auto value = line.substr(pos + 1);
                while (!value.empty() && (value.front() == ' ' || value.front() == '\t')) {
                    value.erase(0, 1);
                }
                while (!value.empty() && (value.back() == '\r' || value.back() == '\n')) {
                    value.pop_back();
                }
                hdrs->headers[std::move(name)] = std::move(value);
            }
            return totalSize;
        } catch (...) {
            return 0;
        }
    }

    auto performHEADOnce(const std::string& url) -> Result<HeadResult> {
        CurlSlistGuard authHeaders;
        CURL* curl = curl_easy_init();
        if (curl == nullptr) {
            return {Error{ErrorCode::Unknown, "CURL init failed"}};
        }
        HeadResult result;
        curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
        curl_easy_setopt(curl, CURLOPT_NOBODY, 1L);
        curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, headerCallback);
        curl_easy_setopt(curl, CURLOPT_HEADERDATA, &result);
        curl_easy_setopt(curl, CURLOPT_TIMEOUT, static_cast<long>(config.requestTimeout));
        configureAuth(curl, authHeaders);
        CURLcode res = curl_easy_perform(curl);
        curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &result.statusCode);
        curl_easy_cleanup(curl);
        if (res != CURLE_OK) {
            healthy.store(false);
            ++errorCount;
            return {Error{ErrorCode::NetworkError, curl_easy_strerror(res)}};
        }

        if (result.statusCode != 0 && result.statusCode != HTTP_NOT_FOUND &&
            !isHttpSuccess(result.statusCode)) {
            healthy.store(false);
            ++errorCount;
            return {
                Error{ErrorCode::NetworkError, "HTTP error: " + std::to_string(result.statusCode)}};
        }

        healthy.store(true);
        return result;
    }

    BackendConfig config;
    std::string scheme;
    std::string host;
    std::string basePath;
    std::unique_ptr<LRUCache> cache;

    auto parseURL(const std::string& url) -> Result<void> {
        // Parse URL: scheme://[user:pass@]host[:port]/path
        static const std::regex urlRegex(
            R"(^(([^:/?#]+):)?(//([^/?#]*))?([^?#]*)(\?([^#]*))?(#(.*))?$)");
        std::smatch match;

        if (!std::regex_match(url, match, urlRegex)) {
            return {Error{ErrorCode::InvalidArgument, "Invalid URL format"}};
        }

        constexpr size_t SCHEME_IDX = 2;
        constexpr size_t AUTHORITY_IDX = 4;
        constexpr size_t PATH_IDX = 5;
        scheme = match[SCHEME_IDX].str();
        std::string authority = match[AUTHORITY_IDX].str();
        basePath = match[PATH_IDX].str();

        // Parse authority for host and credentials
        size_t atPos = authority.find('@');
        if (atPos != std::string::npos) {
            std::string userInfo = authority.substr(0, atPos);
            host = authority.substr(atPos + 1);

            size_t colonPos = userInfo.find(':');
            if (colonPos != std::string::npos) {
                config.credentials["username"] = userInfo.substr(0, colonPos);
                config.credentials["password"] = userInfo.substr(colonPos + 1);
            }
        } else {
            host = authority;
        }

        // Validate scheme
        if (scheme == "s3") {
            return {Error{ErrorCode::NotSupported,
                          "s3:// URLs require the object_storage_s3 backend; URLBackend only "
                          "supports http(s):// and ftp:// endpoints"}};
        }
        if (scheme != "http" && scheme != "https" && scheme != "ftp") {
            return {Error{ErrorCode::InvalidArgument, "Unsupported URL scheme: " + scheme}};
        }

        return {};
    }

    auto buildURL(std::string_view key) const -> Result<std::string> {
        if (key.empty()) {
            return Error{ErrorCode::InvalidArgument, "URL backend key must not be empty"};
        }
        std::size_t segStart = 0;
        for (std::size_t i = 0; i <= key.size(); ++i) {
            if (i < key.size()) {
                const auto ch = static_cast<unsigned char>(key[i]);
                if (ch == '?' || ch == '#' || ch == '\\' || ch < 0x20 || ch == 0x7f) {
                    return Error{ErrorCode::InvalidArgument,
                                 "URL backend key contains forbidden character"};
                }
                if (ch != '/') {
                    continue;
                }
            }
            const auto segment = key.substr(segStart, i - segStart);
            if (segment == "..") {
                return Error{ErrorCode::InvalidArgument,
                             "URL backend key must not contain '..' segments"};
            }
            segStart = i + 1;
        }

        std::string url = scheme + "://" + host + basePath;
        if (!url.empty() && url.back() != '/') {
            url += '/';
        }
        url += yams::common::percentEncode(key, /*encodeSlash=*/false);
        return url;
    }

    auto configureAuth(CURL* curl, CurlSlistGuard& authHeaders) const -> Result<void> {
        if (!config.credentials.empty()) {
            // Use credentials from URL or config
            auto userIt = config.credentials.find("username");
            auto passIt = config.credentials.find("password");

            if (userIt != config.credentials.end() && passIt != config.credentials.end()) {
                curl_easy_setopt(curl, CURLOPT_USERNAME, userIt->second.c_str());
                curl_easy_setopt(curl, CURLOPT_PASSWORD, passIt->second.c_str());
            }

            auto authIt = config.credentials.find("authorization");
            if (authIt != config.credentials.end() && !authIt->second.empty()) {
                std::string headerValue = authIt->second;
                if (headerValue.find(": ") == std::string::npos) {
                    headerValue = "Authorization: " + headerValue;
                }
                curl_slist* updated = curl_slist_append(authHeaders.list, headerValue.c_str());
                if (updated != nullptr) {
                    authHeaders.list = updated;
                    curl_easy_setopt(curl, CURLOPT_HTTPHEADER, authHeaders.list);
                }
            }
        }

        // Check for .netrc file
        curl_easy_setopt(curl, CURLOPT_NETRC, CURL_NETRC_OPTIONAL);

        return {};
    }

    auto performGETOnce(const std::string& url) -> Result<std::vector<std::byte>> {
        CurlSlistGuard authHeaders;
        CURL* curl = curl_easy_init();
        if (curl == nullptr) {
            return {Error{ErrorCode::Unknown, "Failed to initialize CURL"}};
        }

        ResponseBuffer buffer;
        curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, writeCallback);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, &buffer);
        curl_easy_setopt(curl, CURLOPT_TIMEOUT, static_cast<long>(config.requestTimeout));
        curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 1L);

        configureAuth(curl, authHeaders);

        CURLcode res = curl_easy_perform(curl);
        long httpCode = 0;
        curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &httpCode);
        curl_easy_cleanup(curl);

        if (buffer.overflowed) {
            return {
                Error{ErrorCode::ResourceExhausted, "HTTP response exceeded maximum allowed size"}};
        }

        if (res != CURLE_OK) {
            return {Error{ErrorCode::NetworkError, curl_easy_strerror(res)}};
        }

        if (httpCode == HTTP_NOT_FOUND) {
            return {Error{ErrorCode::ChunkNotFound}};
        }

        if (httpCode != 0 && !isHttpSuccess(httpCode)) {
            return {Error{ErrorCode::NetworkError, "HTTP error: " + std::to_string(httpCode)}};
        }

        // Convert to std::byte vector
        std::vector<std::byte> result(buffer.data.size());
        std::ranges::transform(buffer.data, result.begin(),
                               [](uint8_t byteVal) { return std::byte{byteVal}; });

        return result;
    }

    auto performPUTOnce(const std::string& url, std::span<const std::byte> data) -> Result<void> {
        CurlSlistGuard authHeaders;
        CURL* curl = curl_easy_init();
        if (curl == nullptr) {
            return {Error{ErrorCode::Unknown, "Failed to initialize CURL"}};
        }

        ReadData readData{.data = data.data(), .size = data.size(), .offset = 0};

        curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
        curl_easy_setopt(curl, CURLOPT_UPLOAD, 1L);
        curl_easy_setopt(curl, CURLOPT_READFUNCTION, readCallback);
        curl_easy_setopt(curl, CURLOPT_READDATA, &readData);
        curl_easy_setopt(curl, CURLOPT_INFILESIZE_LARGE, static_cast<curl_off_t>(data.size()));
        curl_easy_setopt(curl, CURLOPT_TIMEOUT, static_cast<long>(config.requestTimeout));

        configureAuth(curl, authHeaders);

        CURLcode res = curl_easy_perform(curl);
        long httpCode = 0;
        curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &httpCode);
        curl_easy_cleanup(curl);

        if (res != CURLE_OK) {
            return {Error{ErrorCode::NetworkError, curl_easy_strerror(res)}};
        }

        if (httpCode != 0 && !isHttpSuccess(httpCode)) {
            return {Error{ErrorCode::NetworkError, "HTTP error: " + std::to_string(httpCode)}};
        }

        return {};
    }

    auto performDELETEOnce(const std::string& url) -> Result<void> {
        CurlSlistGuard authHeaders;
        CURL* curl = curl_easy_init();
        if (curl == nullptr) {
            return {Error{ErrorCode::Unknown, "Failed to initialize CURL"}};
        }

        curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
        curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, "DELETE");
        curl_easy_setopt(curl, CURLOPT_TIMEOUT, static_cast<long>(config.requestTimeout));

        configureAuth(curl, authHeaders);

        CURLcode res = curl_easy_perform(curl);
        long httpCode = 0;
        curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &httpCode);
        curl_easy_cleanup(curl);

        if (res != CURLE_OK) {
            return {Error{ErrorCode::NetworkError, curl_easy_strerror(res)}};
        }

        if (httpCode != 0 && httpCode != HTTP_NOT_FOUND && !isHttpSuccess(httpCode)) {
            return {Error{ErrorCode::NetworkError, "HTTP error: " + std::to_string(httpCode)}};
        }

        return {};
    }

    // ---- retry wrappers ----
    auto performGET(const std::string& url) -> Result<std::vector<std::byte>> {
        for (int attempt = 0;; ++attempt) {
            auto result = performGETOnce(url);
            if (result) {
                return result;
            }
            if (attempt >= config.maxRetries || !isRetryable(result.error())) {
                return result;
            }
            backoff(attempt);
        }
    }

    auto performPUT(const std::string& url, std::span<const std::byte> data) -> Result<void> {
        for (int attempt = 0;; ++attempt) {
            auto res = performPUTOnce(url, data);
            if (res) {
                return res;
            }
            if (attempt >= config.maxRetries || !isRetryable(res.error())) {
                return res;
            }
            backoff(attempt);
        }
    }

    auto performDELETE(const std::string& url) -> Result<void> {
        for (int attempt = 0;; ++attempt) {
            auto res = performDELETEOnce(url);
            if (res) {
                return res;
            }
            if (attempt >= config.maxRetries || !isRetryable(res.error())) {
                return res;
            }
            backoff(attempt);
        }
    }

    auto performHEAD(const std::string& url) -> Result<HeadResult> {
        for (int attempt = 0;; ++attempt) {
            auto res = performHEADOnce(url);
            if (res) {
                return res;
            }
            if (attempt >= config.maxRetries || !isRetryable(res.error())) {
                return res;
            }
            backoff(attempt);
        }
    }
};

URLBackend::URLBackend() : pImpl(std::make_unique<Impl>()) {}

URLBackend::~URLBackend() = default;

// duplicate constants removed; see definitions at top of file

auto URLBackend::initialize(const BackendConfig& config) -> Result<void> {
    pImpl->config = config;

    // Parse URL
    if (auto result = pImpl->parseURL(config.url); !result) {
        return result;
    }

    // Initialize cache
    pImpl->cache = std::make_unique<LRUCache>(config.cacheSize, config.cacheTTL);

    // Initialize libcurl globally (thread-safe)
    static std::once_flag curlInitFlag;
    std::call_once(curlInitFlag, []() { curl_global_init(CURL_GLOBAL_ALL); });

    spdlog::info("Initialized URL backend: scheme={}, host={}, path={}", pImpl->scheme, pImpl->host,
                 pImpl->basePath);

    return {};
}

auto URLBackend::store(std::string_view key, std::span<const std::byte> data) -> Result<void> {
    auto url = pImpl->buildURL(key);
    if (!url) {
        return url.error();
    }

    auto result = pImpl->performPUT(url.value(), data);
    if (result && pImpl->cache) {
        // Update cache on successful write
        pImpl->cache->put(std::string(key), std::vector<std::byte>(data.begin(), data.end()));
    }

    return result;
}

auto URLBackend::retrieve(std::string_view key) const -> Result<std::vector<std::byte>> {
    auto url = pImpl->buildURL(key);
    if (!url) {
        return url.error();
    }

    std::string keyStr(key);

    // Check cache first
    if (pImpl->cache) {
        if (auto cached = pImpl->cache->get(keyStr)) {
            spdlog::debug("Cache hit for key: {}", key);
            return cached.value();
        }
    }

    // Fetch from remote
    auto result = pImpl->performGET(url.value());

    if (result && pImpl->cache) {
        // Update cache
        pImpl->cache->put(keyStr, result.value());
    }

    return result;
}

auto URLBackend::exists(std::string_view key) const -> Result<bool> {
    auto url = pImpl->buildURL(key);
    if (!url) {
        return url.error();
    }
    auto headResult = pImpl->performHEAD(url.value());
    if (!headResult) {
        // Convert network errors into false (not found) where appropriate
        if (headResult.error().code == ErrorCode::ChunkNotFound) {
            return false;
        }
        return {headResult.error()};
    }
    // 2xx indicates success; 404 not found; others propagate error
    const auto& headRes = headResult.value();
    long status = headRes.statusCode;
    if (status == HTTP_NOT_FOUND) {
        return false;
    }
    if (status >= HTTP_SUCCESS_LO && status <= HTTP_SUCCESS_HI) {
        return true;
    }
    return {Error{ErrorCode::NetworkError, "HEAD unexpected status: " + std::to_string(status)}};
}

auto URLBackend::remove(std::string_view key) -> Result<void> {
    auto url = pImpl->buildURL(key);
    if (!url) {
        return url.error();
    }
    auto result = pImpl->performDELETE(url.value());
    if (result && pImpl->cache) {
        pImpl->cache->erase(std::string(key));
    }
    return result;
}

auto URLBackend::list(std::string_view prefix) const -> Result<std::vector<std::string>> {
    if (pImpl->scheme != "http" && pImpl->scheme != "https") {
        spdlog::warn("List operation not implemented for URL backend scheme '{}'", pImpl->scheme);
        return Error{ErrorCode::NotImplemented,
                     "List operation not implemented for URL backend scheme '" + pImpl->scheme +
                         "'"};
    }

    std::string url = pImpl->scheme + "://" + pImpl->host + pImpl->basePath;
    if (!url.empty() && url.back() != '/') {
        url += '/';
    }
    if (!prefix.empty()) {
        url += "?prefix=";
        url += yams::common::percentEncode(prefix, /*encodeSlash=*/true);
    }

    CurlSlistGuard authHeaders;
    CURL* curl = curl_easy_init();
    if (curl == nullptr) {
        return Error{ErrorCode::NetworkError, "Failed to initialize CURL for listing"};
    }

    ResponseBuffer buffer;
    curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, writeCallback);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &buffer);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, static_cast<long>(pImpl->config.requestTimeout));
    curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 1L);
    pImpl->configureAuth(curl, authHeaders);

    CURLcode res = curl_easy_perform(curl);
    long httpCode = 0;
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &httpCode);
    curl_easy_cleanup(curl);

    if (buffer.overflowed) {
        return Error{ErrorCode::ResourceExhausted,
                     "List HTTP response exceeded maximum allowed size"};
    }

    if (res != CURLE_OK) {
        return Error{ErrorCode::NetworkError, curl_easy_strerror(res)};
    }
    if (httpCode == 404) {
        return std::vector<std::string>{};
    }
    if (!isHttpSuccess(httpCode)) {
        return Error{ErrorCode::NetworkError, "List HTTP error: " + std::to_string(httpCode)};
    }

    std::vector<std::string> keys;
    std::string_view body(reinterpret_cast<const char*>(buffer.data.data()), buffer.data.size());
    size_t pos = 0;
    while (pos < body.size()) {
        size_t nl = body.find('\n', pos);
        std::string_view line;
        if (nl == std::string_view::npos) {
            line = body.substr(pos);
            pos = body.size();
        } else {
            line = body.substr(pos, nl - pos);
            pos = nl + 1;
        }
        while (!line.empty() && line.back() == '\r') {
            line.remove_suffix(1);
        }
        if (!line.empty()) {
            keys.emplace_back(line);
        }
    }

    return keys;
}

auto URLBackend::getStats() const -> Result<::yams::StorageStats> {
    // Return basic stats - could be enhanced with remote metrics
    ::yams::StorageStats stats;
    return stats;
}

auto URLBackend::storeAsync(std::string_view key, std::span<const std::byte> data)
    -> std::future<Result<void>> {
    return std::async(
        std::launch::async,
        [this, key = std::string(key), data = std::vector<std::byte>(data.begin(), data.end())]() {
            return store(key, data);
        });
}

auto URLBackend::retrieveAsync(std::string_view key) const
    -> std::future<Result<std::vector<std::byte>>> {
    return std::async(std::launch::async,
                      [this, key = std::string(key)]() { return retrieve(key); });
}

auto URLBackend::getType() const -> std::string {
    return pImpl->scheme;
}

auto URLBackend::flush() -> Result<void> {
    if (pImpl->cache) {
        pImpl->cache->clear();
    }
    return {};
}

} // namespace yams::storage
