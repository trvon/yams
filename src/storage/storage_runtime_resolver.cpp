#include <yams/storage/storage_runtime_resolver.h>

#include <yams/common/string_utils.h>
#include <yams/config/config_helpers.h>
#include <yams/config/detail/config_parse_utils.h>
#include <yams/storage/storage_backend.h>
#include <yams/storage/storage_backend_engine_adapter.h>

#include <nlohmann/json.hpp>
#include <curl/curl.h>

#if defined(__APPLE__)
#include <TargetConditionals.h>
#include <CoreFoundation/CoreFoundation.h>
#include <Security/Security.h>
#endif

#include <algorithm>
#include <cctype>
#include <limits>
#include <map>
#include <mutex>
#include <regex>

namespace yams::storage {

namespace {

using yams::common::asciiToLowerCopy;
using yams::common::trimCopy;

std::string expandTilde(std::string_view value) {
    return yams::config::expand_tilde(std::string(value)).string();
}

std::string normalizeS3Endpoint(std::string endpoint) {
    endpoint = trimCopy(endpoint);
    if (endpoint.empty()) {
        return endpoint;
    }

    if (endpoint.rfind("https://", 0) == 0) {
        endpoint.erase(0, 8);
    } else if (endpoint.rfind("http://", 0) == 0) {
        endpoint.erase(0, 7);
    }

    while (!endpoint.empty() && endpoint.back() == '/') {
        endpoint.pop_back();
    }

    auto slashPos = endpoint.find('/');
    if (slashPos != std::string::npos) {
        endpoint = endpoint.substr(0, slashPos);
    }
    return endpoint;
}

bool endsWith(std::string_view value, std::string_view suffix) {
    if (suffix.size() > value.size()) {
        return false;
    }
    return value.compare(value.size() - suffix.size(), suffix.size(), suffix) == 0;
}

bool isHexAccountId(std::string_view value) {
    if (value.size() != 32) {
        return false;
    }
    return std::all_of(value.begin(), value.end(),
                       [](unsigned char c) { return std::isxdigit(c) != 0; });
}

std::optional<std::string> parseS3BucketFromUrl(std::string_view url) {
    std::string value = trimCopy(std::string(url));
    if (value.rfind("s3://", 0) != 0) {
        return std::nullopt;
    }
    std::string rest = value.substr(5);
    if (rest.empty()) {
        return std::nullopt;
    }
    const auto slash = rest.find('/');
    std::string bucket = (slash == std::string::npos) ? rest : rest.substr(0, slash);
    bucket = trimCopy(bucket);
    if (bucket.empty()) {
        return std::nullopt;
    }
    return bucket;
}

std::string stripBearerPrefix(std::string value) {
    value = trimCopy(value);
    if (value.size() >= 7) {
        std::string prefix = asciiToLowerCopy(value.substr(0, 7));
        if (prefix == "bearer ") {
            return trimCopy(value.substr(7));
        }
    }
    return value;
}

constexpr size_t kMaxCloudflareResponseBytes = 4ULL * 1024ULL * 1024ULL;

struct CloudflareResponseBuffer {
    std::string body;
    bool overflowed{false};
};

size_t writeResponse(char* ptr, size_t size, size_t nmemb, void* userdata) {
    if (!userdata) {
        return 0;
    }
    auto* buf = static_cast<CloudflareResponseBuffer*>(userdata);
    if (size != 0 && nmemb > std::numeric_limits<size_t>::max() / size) {
        buf->overflowed = true;
        return 0;
    }
    const size_t bytes = size * nmemb;
    if (bytes == 0) {
        return 0;
    }
    if (!ptr || bytes > kMaxCloudflareResponseBytes - buf->body.size()) {
        buf->overflowed = true;
        return 0;
    }
    try {
        buf->body.append(ptr, bytes);
        return bytes;
    } catch (...) {
        buf->overflowed = true;
        return 0;
    }
}

struct CloudflareApiResponse {
    long statusCode{0};
    std::string body;
};

std::optional<std::string> extractJsonStringField(const std::string& body, const std::string& field,
                                                  bool requireResultObject = false) {
    std::string pattern;
    if (requireResultObject) {
        pattern =
            "\\\"result\\\"\\s*:\\s*\\{[\\s\\S]*?\\\"" + field + "\\\"\\s*:\\s*\\\"([^\\\"]+)\\\"";
    } else {
        pattern = "\\\"" + field + "\\\"\\s*:\\s*\\\"([^\\\"]+)\\\"";
    }
    std::regex re(pattern);
    std::smatch m;
    if (!std::regex_search(body, m, re) || m.size() < 2) {
        return std::nullopt;
    }
    return m[1].str();
}

std::string extractCloudflareErrorMessage(const std::string& body) {
    auto msg = extractJsonStringField(body, "message", false);
    if (!msg || msg->empty()) {
        return "unknown error";
    }
    return *msg;
}

bool cloudflareCallSucceeded(const std::string& body) {
    static const std::regex kSuccessTrue("\\\"success\\\"\\s*:\\s*true");
    return std::regex_search(body, kSuccessTrue);
}

Result<CloudflareApiResponse> callCloudflareApi(const std::string& method, const std::string& url,
                                                const std::string& bearerToken,
                                                const std::string* payload = nullptr) {
    static std::once_flag curlInitOnce;
    std::call_once(curlInitOnce, []() { curl_global_init(CURL_GLOBAL_ALL); });

    CURL* curl = curl_easy_init();
    if (!curl) {
        return Error{ErrorCode::InternalError, "Failed to initialize curl"};
    }

    CloudflareResponseBuffer responseBuf;
    std::string requestBody;
    struct curl_slist* headers = nullptr;
    auto cleanup = [&]() {
        if (headers) {
            curl_slist_free_all(headers);
            headers = nullptr;
        }
        curl_easy_cleanup(curl);
    };

    curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, 20L);
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, writeResponse);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &responseBuf);
    curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 0L);

    std::string authHeader = "Authorization: Bearer " + bearerToken;
    headers = curl_slist_append(headers, authHeader.c_str());
    headers = curl_slist_append(headers, "Accept: application/json");

    if (method == "POST") {
        headers = curl_slist_append(headers, "Content-Type: application/json");
        requestBody = payload ? *payload : "{}";
        curl_easy_setopt(curl, CURLOPT_POST, 1L);
        curl_easy_setopt(curl, CURLOPT_POSTFIELDS, requestBody.c_str());
        curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE, requestBody.size());
    } else if (method == "GET") {
        curl_easy_setopt(curl, CURLOPT_HTTPGET, 1L);
    } else {
        cleanup();
        return Error{ErrorCode::InvalidArgument,
                     "Unsupported HTTP method for Cloudflare API call: " + method};
    }

    curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);

    const CURLcode performCode = curl_easy_perform(curl);
    long httpStatus = 0;
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &httpStatus);

    if (responseBuf.overflowed) {
        cleanup();
        return Error{ErrorCode::ResourceExhausted,
                     "Cloudflare API response exceeded maximum allowed size"};
    }

    if (performCode != CURLE_OK) {
        std::string err =
            std::string("Cloudflare API request failed: ") + curl_easy_strerror(performCode);
        cleanup();
        return Error{ErrorCode::NetworkError, err};
    }

    if (httpStatus >= 400) {
        std::string message =
            "Cloudflare API request failed (HTTP " + std::to_string(httpStatus) + ")";
        message += ": " + extractCloudflareErrorMessage(responseBuf.body);
        cleanup();
        return Error{ErrorCode::PermissionDenied, message};
    }

    if (!cloudflareCallSucceeded(responseBuf.body)) {
        std::string message = "Cloudflare API returned success=false: ";
        message += extractCloudflareErrorMessage(responseBuf.body);
        cleanup();
        return Error{ErrorCode::PermissionDenied, message};
    }

    CloudflareApiResponse response;
    response.statusCode = httpStatus;
    response.body = std::move(responseBuf.body);
    cleanup();
    return response;
}

Result<int> parsePositiveInt(const std::string& raw, const std::string& keyName) {
    try {
        const int value = std::stoi(raw);
        if (value <= 0) {
            return Error{ErrorCode::InvalidArgument, keyName + " must be > 0"};
        }
        return value;
    } catch (...) {
        return Error{ErrorCode::InvalidArgument,
                     "Invalid integer for " + keyName + ": '" + raw + "'"};
    }
}

struct R2TemporaryCredentials {
    std::string accessKeyId;
    std::string secretAccessKey;
    std::string sessionToken;
};

Result<std::string> resolveCloudflareTokenId(const std::string& accountId,
                                             const std::string& apiToken) {
    auto verify = callCloudflareApi(
        "GET", "https://api.cloudflare.com/client/v4/accounts/" + accountId + "/tokens/verify",
        apiToken);
    if (!verify) {
        return verify.error();
    }
    auto id = extractJsonStringField(verify.value().body, "id", true);
    if (!id || id->empty()) {
        return Error{ErrorCode::InvalidData, "Cloudflare token verify response missing result.id"};
    }
    return *id;
}

Result<R2TemporaryCredentials>
requestR2TemporaryCredentials(const std::string& accountId, const std::string& bucket,
                              const std::string& apiToken, const std::string& parentAccessKeyId,
                              const std::string& permission, int ttlSeconds) {
    const std::string payload = nlohmann::json{
        {"bucket", bucket},
        {"parentAccessKeyId", parentAccessKeyId},
        {"permission", permission},
        {"ttlSeconds", ttlSeconds}}.dump();

    auto response = callCloudflareApi("POST",
                                      "https://api.cloudflare.com/client/v4/accounts/" + accountId +
                                          "/r2/temp-access-credentials",
                                      apiToken, &payload);
    if (!response) {
        return response.error();
    }

    auto accessKeyId = extractJsonStringField(response.value().body, "accessKeyId", true);
    auto secretAccessKey = extractJsonStringField(response.value().body, "secretAccessKey", true);
    auto sessionToken = extractJsonStringField(response.value().body, "sessionToken", true);
    if (!accessKeyId || !secretAccessKey || !sessionToken) {
        return Error{ErrorCode::InvalidData,
                     "Cloudflare temp-credentials response missing expected credential fields"};
    }

    R2TemporaryCredentials creds;
    creds.accessKeyId = *accessKeyId;
    creds.secretAccessKey = *secretAccessKey;
    creds.sessionToken = *sessionToken;
    return creds;
}

bool parseBool(std::string_view raw) {
    return yams::config::detail::parseTomlBool(raw).value_or(false);
}

std::string getOrDefault(const std::map<std::string, std::string>& cfg, const std::string& key,
                         const std::string& fallback = {}) {
    auto it = cfg.find(key);
    if (it == cfg.end()) {
        return fallback;
    }
    return trimCopy(it->second);
}

} // namespace

std::size_t testingWriteResponse(char* ptr, std::size_t size, std::size_t nmemb, void* userdata) {
    if (!userdata) {
        return writeResponse(ptr, size, nmemb, nullptr);
    }
    auto* out = static_cast<std::string*>(userdata);
    CloudflareResponseBuffer buf;
    buf.body = std::move(*out);
    const std::size_t written = writeResponse(ptr, size, nmemb, &buf);
    *out = std::move(buf.body);
    return written;
}

Result<std::string> loadCloudflareApiTokenFromKeychain(std::string_view accountIdView) {
#if defined(__APPLE__) && TARGET_OS_OSX
    const std::string accountId = trimCopy(std::string(accountIdView));
    if (accountId.empty()) {
        return Error{ErrorCode::InvalidArgument,
                     "Account id is required for keychain token lookup"};
    }

    constexpr const char* kService = "ai.yams.r2.api_token";
    CFStringRef serviceRef =
        CFStringCreateWithCString(kCFAllocatorDefault, kService, kCFStringEncodingUTF8);
    CFStringRef accountRef =
        CFStringCreateWithCString(kCFAllocatorDefault, accountId.c_str(), kCFStringEncodingUTF8);
    if (serviceRef == nullptr || accountRef == nullptr) {
        if (serviceRef != nullptr)
            CFRelease(serviceRef);
        if (accountRef != nullptr)
            CFRelease(accountRef);
        return Error{ErrorCode::InternalError, "Failed to allocate CoreFoundation keychain keys"};
    }

    const void* keys[] = {kSecClass, kSecAttrService, kSecAttrAccount, kSecReturnData,
                          kSecMatchLimit};
    const void* values[] = {kSecClassGenericPassword, serviceRef, accountRef, kCFBooleanTrue,
                            kSecMatchLimitOne};
    CFDictionaryRef query =
        CFDictionaryCreate(kCFAllocatorDefault, keys, values, static_cast<CFIndex>(std::size(keys)),
                           &kCFTypeDictionaryKeyCallBacks, &kCFTypeDictionaryValueCallBacks);
    CFRelease(serviceRef);
    CFRelease(accountRef);
    if (query == nullptr) {
        return Error{ErrorCode::InternalError, "Failed to build keychain lookup query"};
    }

    CFTypeRef resultRef = nullptr;
    const OSStatus status = SecItemCopyMatching(query, &resultRef);
    CFRelease(query);
    if (status == errSecItemNotFound) {
        if (resultRef != nullptr)
            CFRelease(resultRef);
        return Error{ErrorCode::NotFound, "No keychain token found for account id " + accountId};
    }
    if (status != errSecSuccess) {
        if (resultRef != nullptr)
            CFRelease(resultRef);
        return Error{ErrorCode::PermissionDenied,
                     "Keychain lookup failed (status " + std::to_string(status) + ")"};
    }

    std::string token;
    if (resultRef != nullptr && CFGetTypeID(resultRef) == CFDataGetTypeID()) {
        auto dataRef = static_cast<CFDataRef>(resultRef);
        const auto len = CFDataGetLength(dataRef);
        const auto* ptr = CFDataGetBytePtr(dataRef);
        if (ptr != nullptr && len > 0) {
            token.assign(reinterpret_cast<const char*>(ptr), static_cast<std::size_t>(len));
        }
    }
    if (resultRef != nullptr) {
        CFRelease(resultRef);
    }

    token = trimCopy(token);
    if (token.empty()) {
        return Error{ErrorCode::InvalidData,
                     "Keychain token entry is empty for account id " + accountId};
    }
    return token;
#else
    (void)accountIdView;
    return Error{ErrorCode::NotSupported, "Keychain token lookup is only supported on macOS"};
#endif
}

Result<void> storeCloudflareApiTokenInKeychain(std::string_view accountIdView,
                                               std::string_view apiTokenView) {
#if defined(__APPLE__) && TARGET_OS_OSX
    const std::string accountId = trimCopy(std::string(accountIdView));
    const std::string apiToken = trimCopy(std::string(apiTokenView));
    if (accountId.empty()) {
        return Error{ErrorCode::InvalidArgument,
                     "Account id is required for keychain token storage"};
    }
    if (apiToken.empty()) {
        return Error{ErrorCode::InvalidArgument,
                     "API token is required for keychain token storage"};
    }

    constexpr const char* kService = "ai.yams.r2.api_token";
    CFStringRef serviceRef =
        CFStringCreateWithCString(kCFAllocatorDefault, kService, kCFStringEncodingUTF8);
    CFStringRef accountRef =
        CFStringCreateWithCString(kCFAllocatorDefault, accountId.c_str(), kCFStringEncodingUTF8);
    CFDataRef valueRef =
        CFDataCreate(kCFAllocatorDefault, reinterpret_cast<const UInt8*>(apiToken.data()),
                     static_cast<CFIndex>(apiToken.size()));
    if (serviceRef == nullptr || accountRef == nullptr || valueRef == nullptr) {
        if (serviceRef != nullptr)
            CFRelease(serviceRef);
        if (accountRef != nullptr)
            CFRelease(accountRef);
        if (valueRef != nullptr)
            CFRelease(valueRef);
        return Error{ErrorCode::InternalError, "Failed to allocate CoreFoundation keychain data"};
    }

    const void* addKeys[] = {kSecClass, kSecAttrService, kSecAttrAccount, kSecValueData};
    const void* addValues[] = {kSecClassGenericPassword, serviceRef, accountRef, valueRef};
    CFDictionaryRef addDict = CFDictionaryCreate(
        kCFAllocatorDefault, addKeys, addValues, static_cast<CFIndex>(std::size(addKeys)),
        &kCFTypeDictionaryKeyCallBacks, &kCFTypeDictionaryValueCallBacks);
    if (addDict == nullptr) {
        CFRelease(serviceRef);
        CFRelease(accountRef);
        CFRelease(valueRef);
        return Error{ErrorCode::InternalError, "Failed to build keychain add dictionary"};
    }

    OSStatus status = SecItemAdd(addDict, nullptr);
    CFRelease(addDict);
    if (status == errSecDuplicateItem) {
        const void* matchKeys[] = {kSecClass, kSecAttrService, kSecAttrAccount};
        const void* matchValues[] = {kSecClassGenericPassword, serviceRef, accountRef};
        const void* updateKeys[] = {kSecValueData};
        const void* updateValues[] = {valueRef};
        CFDictionaryRef matchQuery = CFDictionaryCreate(
            kCFAllocatorDefault, matchKeys, matchValues, static_cast<CFIndex>(std::size(matchKeys)),
            &kCFTypeDictionaryKeyCallBacks, &kCFTypeDictionaryValueCallBacks);
        CFDictionaryRef updateAttrs =
            CFDictionaryCreate(kCFAllocatorDefault, updateKeys, updateValues,
                               static_cast<CFIndex>(std::size(updateKeys)),
                               &kCFTypeDictionaryKeyCallBacks, &kCFTypeDictionaryValueCallBacks);
        if (matchQuery == nullptr || updateAttrs == nullptr) {
            if (matchQuery != nullptr)
                CFRelease(matchQuery);
            if (updateAttrs != nullptr)
                CFRelease(updateAttrs);
            CFRelease(serviceRef);
            CFRelease(accountRef);
            CFRelease(valueRef);
            return Error{ErrorCode::InternalError, "Failed to build keychain update query"};
        }
        status = SecItemUpdate(matchQuery, updateAttrs);
        CFRelease(matchQuery);
        CFRelease(updateAttrs);
    }

    CFRelease(serviceRef);
    CFRelease(accountRef);
    CFRelease(valueRef);

    if (status != errSecSuccess) {
        return Error{ErrorCode::PermissionDenied,
                     "Keychain token storage failed (status " + std::to_string(status) + ")"};
    }
    return {};
#else
    (void)accountIdView;
    (void)apiTokenView;
    return Error{ErrorCode::NotSupported, "Keychain token storage is only supported on macOS"};
#endif
}

bool looksLikeCloudflareApiBearerToken(std::string_view value) {
    std::string raw = trimCopy(std::string(value));
    if (raw.empty()) {
        return false;
    }

    std::string lowered = asciiToLowerCopy(raw);
    if (lowered.rfind("bearer ", 0) == 0) {
        return true;
    }

    std::string token = stripBearerPrefix(raw);
    if (token.size() < 30) {
        return false;
    }

    const bool hasTokenSeparator =
        token.find('-') != std::string::npos || token.find('.') != std::string::npos;
    if (!hasTokenSeparator) {
        return false;
    }

    return std::all_of(token.begin(), token.end(), [](unsigned char c) {
        return std::isalnum(c) != 0 || c == '-' || c == '_' || c == '.';
    });
}

std::string extractCloudflareR2AccountId(std::string_view endpointHost) {
    std::string host = asciiToLowerCopy(normalizeS3Endpoint(std::string(endpointHost)));
    if (host.empty()) {
        return {};
    }

    constexpr std::string_view kDefaultSuffix = ".r2.cloudflarestorage.com";
    constexpr std::string_view kEuSuffix = ".eu.r2.cloudflarestorage.com";
    constexpr std::string_view kFedrampSuffix = ".fedramp.r2.cloudflarestorage.com";

    std::string accountLabel;
    if (endsWith(host, kDefaultSuffix)) {
        accountLabel = host.substr(0, host.size() - kDefaultSuffix.size());
    } else if (endsWith(host, kEuSuffix)) {
        accountLabel = host.substr(0, host.size() - kEuSuffix.size());
    } else if (endsWith(host, kFedrampSuffix)) {
        accountLabel = host.substr(0, host.size() - kFedrampSuffix.size());
    } else {
        return {};
    }

    if (accountLabel.find('.') != std::string::npos || !isHexAccountId(accountLabel)) {
        return {};
    }
    return accountLabel;
}

bool isCloudflareR2EndpointHost(std::string_view endpointHost) {
    return !extractCloudflareR2AccountId(endpointHost).empty();
}

std::optional<RemoteFallbackPolicy> parseRemoteFallbackPolicy(std::string value) {
    value = asciiToLowerCopy(trimCopy(value));
    if (value.empty() || value == "strict") {
        return RemoteFallbackPolicy::Strict;
    }
    if (value == "fallback_local_if_configured") {
        return RemoteFallbackPolicy::FallbackLocalIfConfigured;
    }
    return std::nullopt;
}

const char* toString(RemoteFallbackPolicy policy) {
    switch (policy) {
        case RemoteFallbackPolicy::Strict:
            return "strict";
        case RemoteFallbackPolicy::FallbackLocalIfConfigured:
            return "fallback_local_if_configured";
    }
    return "strict";
}

Result<StorageBootstrapDecision>
resolveStorageBootstrapDecision(const std::filesystem::path& configPath,
                                const std::filesystem::path& requestedDataDir,
                                std::optional<std::string> engineOverride) {
    StorageBootstrapDecision decision;
    decision.requestedDataDir = requestedDataDir;
    decision.activeDataDir = requestedDataDir;

    const auto cfg = yams::config::parse_simple_toml(configPath);
    std::string configuredEngine =
        engineOverride ? asciiToLowerCopy(*engineOverride)
                       : asciiToLowerCopy(getOrDefault(cfg, "storage.engine", "local"));
    if (configuredEngine.empty()) {
        configuredEngine = "local";
    }
    decision.configuredEngine = configuredEngine;

    const auto fallbackPolicyRaw = getOrDefault(cfg, "storage.s3.fallback_policy", "strict");
    auto fallbackPolicy = parseRemoteFallbackPolicy(fallbackPolicyRaw);
    if (!fallbackPolicy) {
        return Error{ErrorCode::InvalidArgument,
                     "Invalid storage.s3.fallback_policy: '" + fallbackPolicyRaw + "'"};
    }
    decision.fallbackPolicy = *fallbackPolicy;

    std::string fallbackRaw = getOrDefault(cfg, "storage.s3.fallback_local_data_dir", "");
    fallbackRaw = expandTilde(fallbackRaw);
    if (!fallbackRaw.empty()) {
        decision.fallbackLocalDataDir = std::filesystem::path(fallbackRaw);
    }

    if (configuredEngine == "local" || configuredEngine == "filesystem") {
        decision.activeEngine = "local";
        return decision;
    }

    if (configuredEngine != "s3") {
        return Error{ErrorCode::InvalidArgument,
                     "Unsupported storage.engine value: '" + configuredEngine + "'"};
    }

    BackendConfig backendConfig;
    backendConfig.type = "s3";
    backendConfig.url = getOrDefault(cfg, "storage.s3.url", "");
    backendConfig.region = getOrDefault(cfg, "storage.s3.region", "us-east-1");
    backendConfig.usePathStyle = parseBool(getOrDefault(cfg, "storage.s3.use_path_style", "false"));
    const auto endpointRaw = trimCopy(getOrDefault(cfg, "storage.s3.endpoint", ""));
    const auto endpointHost = normalizeS3Endpoint(endpointRaw);
    backendConfig.credentials["endpoint"] = endpointRaw.empty() ? endpointHost : endpointRaw;

    auto failWithOrFallback = [&](const std::string& reason) -> Result<StorageBootstrapDecision> {
        if (decision.fallbackPolicy == RemoteFallbackPolicy::FallbackLocalIfConfigured &&
            !decision.fallbackLocalDataDir.empty()) {
            decision.activeEngine = "local";
            decision.activeDataDir = decision.fallbackLocalDataDir;
            decision.fallbackTriggered = true;
            decision.fallbackReason = reason;
            return decision;
        }

        if (decision.fallbackPolicy == RemoteFallbackPolicy::FallbackLocalIfConfigured &&
            decision.fallbackLocalDataDir.empty()) {
            return Error{
                ErrorCode::InvalidState,
                reason + " (fallback requested but storage.s3.fallback_local_data_dir is empty)"};
        }

        return Error{ErrorCode::InvalidState, reason};
    };

    if (backendConfig.url.empty()) {
        return failWithOrFallback("storage.engine is 's3' but storage.s3.url is not configured");
    }

    const auto r2AuthModeRaw = getOrDefault(cfg, "storage.s3.r2.auth_mode",
                                            getOrDefault(cfg, "storage.s3.r2_auth_mode", "direct"));
    std::string r2AuthMode = asciiToLowerCopy(trimCopy(r2AuthModeRaw));
    if (r2AuthMode.empty()) {
        r2AuthMode = "direct";
    }
    if (r2AuthMode != "direct" && r2AuthMode != "temp_credentials") {
        return Error{ErrorCode::InvalidArgument, "Invalid storage.s3.r2.auth_mode: '" +
                                                     r2AuthModeRaw +
                                                     "' (expected 'direct' or 'temp_credentials')"};
    }

    const bool isR2Endpoint = isCloudflareR2EndpointHost(endpointHost);

    const auto accessKey = getOrDefault(cfg, "storage.s3.access_key", "");
    const auto secretKey = getOrDefault(cfg, "storage.s3.secret_key", "");
    const auto sessionToken = getOrDefault(cfg, "storage.s3.session_token", "");

    if (r2AuthMode == "temp_credentials") {
        if (!isR2Endpoint) {
            return failWithOrFallback(
                "storage.s3.r2.auth_mode is 'temp_credentials' but storage.s3.endpoint is not a "
                "Cloudflare R2 endpoint");
        }

        const auto bucket = parseS3BucketFromUrl(backendConfig.url);
        if (!bucket) {
            return failWithOrFallback(
                "storage.s3.r2.auth_mode is 'temp_credentials' but storage.s3.url is missing a "
                "valid bucket (expected s3://<bucket>/<optional-prefix>)");
        }

        std::string accountId = getOrDefault(cfg, "storage.s3.r2.account_id",
                                             getOrDefault(cfg, "storage.s3.r2_account_id", ""));
        accountId = trimCopy(accountId);
        const std::string endpointAccountId = extractCloudflareR2AccountId(endpointHost);
        if (!accountId.empty() && !endpointAccountId.empty() && accountId != endpointAccountId) {
            return failWithOrFallback(
                "storage.s3.r2.account_id does not match account id in storage.s3.endpoint "
                "(" +
                accountId + " vs " + endpointAccountId + ")");
        }
        if (accountId.empty()) {
            accountId = endpointAccountId;
        }
        if (!isHexAccountId(accountId)) {
            return failWithOrFallback(
                "storage.s3.r2.auth_mode is 'temp_credentials' but account_id is missing or "
                "invalid (set storage.s3.r2.account_id or use a canonical R2 endpoint)");
        }

        std::string apiToken = getOrDefault(cfg, "storage.s3.r2.api_token",
                                            getOrDefault(cfg, "storage.s3.r2_api_token", ""));
        if (apiToken.empty()) {
            if (const auto envToken = yams::config::getenv_nonempty("YAMS_R2_API_TOKEN")) {
                apiToken = *envToken;
            }
        }
        if (apiToken.empty()) {
            if (const auto cfToken = yams::config::getenv_nonempty("CLOUDFLARE_API_TOKEN")) {
                apiToken = *cfToken;
            }
        }
        if (apiToken.empty()) {
            auto keychainToken = loadCloudflareApiTokenFromKeychain(accountId);
            if (keychainToken) {
                apiToken = keychainToken.value();
            } else if (keychainToken.error().code != ErrorCode::NotFound &&
                       keychainToken.error().code != ErrorCode::NotSupported) {
                return failWithOrFallback("Failed to read Cloudflare API token from keychain: " +
                                          keychainToken.error().message);
            }
        }
        apiToken = trimCopy(apiToken);
        if (apiToken.empty()) {
            return failWithOrFallback(
                "storage.s3.r2.auth_mode is 'temp_credentials' but no API token is configured "
                "(set storage.s3.r2.api_token, YAMS_R2_API_TOKEN/CLOUDFLARE_API_TOKEN, or "
                "store a keychain token for this account)");
        }

        std::string parentAccessKeyId =
            getOrDefault(cfg, "storage.s3.r2.parent_access_key_id",
                         getOrDefault(cfg, "storage.s3.r2_parent_access_key_id", ""));
        parentAccessKeyId = trimCopy(parentAccessKeyId);
        if (parentAccessKeyId.empty()) {
            auto parentId = resolveCloudflareTokenId(accountId, apiToken);
            if (!parentId) {
                return failWithOrFallback(
                    "Failed to resolve Cloudflare token id for R2 temp credentials: " +
                    parentId.error().message);
            }
            parentAccessKeyId = parentId.value();
        }

        std::string permission = asciiToLowerCopy(trimCopy(
            getOrDefault(cfg, "storage.s3.r2.permission",
                         getOrDefault(cfg, "storage.s3.r2_permission", "object-read-write"))));
        if (permission.empty()) {
            permission = "object-read-write";
        }
        if (permission != "object-read-write" && permission != "object-read-only") {
            return Error{ErrorCode::InvalidArgument,
                         "Invalid storage.s3.r2.permission: '" + permission +
                             "' (expected 'object-read-write' or 'object-read-only')"};
        }

        std::string ttlRaw = getOrDefault(cfg, "storage.s3.r2.ttl_seconds",
                                          getOrDefault(cfg, "storage.s3.r2_ttl_seconds", "3600"));
        ttlRaw = trimCopy(ttlRaw);
        if (ttlRaw.empty()) {
            ttlRaw = "3600";
        }
        auto ttlSeconds = parsePositiveInt(ttlRaw, "storage.s3.r2.ttl_seconds");
        if (!ttlSeconds) {
            return ttlSeconds.error();
        }

        auto tempCreds = requestR2TemporaryCredentials(
            accountId, bucket.value(), apiToken, parentAccessKeyId, permission, ttlSeconds.value());
        if (!tempCreds) {
            return failWithOrFallback("Failed to acquire Cloudflare R2 temporary credentials: " +
                                      tempCreds.error().message);
        }

        backendConfig.credentials["access_key"] = tempCreds.value().accessKeyId;
        backendConfig.credentials["secret_key"] = tempCreds.value().secretAccessKey;
        backendConfig.credentials["session_token"] = tempCreds.value().sessionToken;
        if (asciiToLowerCopy(backendConfig.region) == "us-east-1") {
            backendConfig.region = "auto";
        }
    } else {
        if (isR2Endpoint && looksLikeCloudflareApiBearerToken(accessKey)) {
            return failWithOrFallback(
                "storage.s3.access_key looks like a Cloudflare API bearer token. Use "
                "storage.s3.r2.auth_mode='temp_credentials' with storage.s3.r2.api_token "
                "instead of placing bearer tokens in storage.s3.access_key");
        }
        if (!accessKey.empty()) {
            backendConfig.credentials["access_key"] = accessKey;
        }
        if (!secretKey.empty()) {
            backendConfig.credentials["secret_key"] = secretKey;
        }
        if (!sessionToken.empty()) {
            backendConfig.credentials["session_token"] = sessionToken;
        }
    }

    decision.backendConfig = backendConfig;

    auto backend = StorageBackendFactory::create(backendConfig);
    if (!backend) {
        return failWithOrFallback("Failed to initialize configured S3 backend");
    }

    auto engine = createStorageEngineFromBackend(std::move(backend));
    if (!engine) {
        return failWithOrFallback(
            "Failed to create storage engine adapter for configured S3 backend");
    }

    decision.activeEngine = "s3";
    decision.storageEngineOverride = std::move(engine);
    return decision;
}

} // namespace yams::storage
