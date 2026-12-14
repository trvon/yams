#include <yams/storage/s3_signer.h>
#include <yams/storage/storage_runtime_resolver.h>

#include <yams/crypto/encoding.h>
#include <yams/crypto/kdf.h>
#include <yams/crypto/openssl_raii.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <iomanip>
#include <regex>
#include <span>
#include <sstream>
#include <string_view>

namespace yams::storage {

namespace {

std::string toLower(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(),
                   [](unsigned char c) { return (char)std::tolower(c); });
    return s;
}

std::string trimWhitespace(std::string s) {
    const auto first = s.find_first_not_of(" \t\r\n");
    if (first == std::string::npos) {
        return {};
    }
    const auto last = s.find_last_not_of(" \t\r\n");
    return s.substr(first, last - first + 1);
}

struct ParsedUrl {
    std::string scheme;
    std::string host;
    std::string path;  // begins with '/'
    std::string query; // without leading '?'
};

ParsedUrl parseUrl(const std::string& url) {
    ParsedUrl pu;
    auto pos = url.find("://");
    if (pos == std::string::npos)
        return pu;
    pu.scheme = url.substr(0, pos);
    auto rest = url.substr(pos + 3);
    auto slash = rest.find('/');
    if (slash == std::string::npos) {
        pu.host = rest;
        pu.path = "/";
    } else {
        pu.host = rest.substr(0, slash);
        auto pathQuery = rest.substr(slash);
        auto qpos = pathQuery.find('?');
        if (qpos == std::string::npos) {
            pu.path = pathQuery;
        } else {
            pu.path = pathQuery.substr(0, qpos);
            pu.query = pathQuery.substr(qpos + 1);
        }
    }
    return pu;
}

std::string formatAmzDate(std::string* outShortDate) {
    // NOLINTNEXTLINE(concurrency-mt-unsafe): read-only test date override, allowlisted.
    if (const char* fixed = std::getenv("YAMS_S3_SIGNER_FIXED_AMZ_DATE")) {
        std::string ts = trimWhitespace(fixed);
        if (ts.size() >= 8) {
            if (outShortDate) {
                *outShortDate = ts.substr(0, 8);
            }
            return ts;
        }
    }

    using namespace std::chrono;
    auto now = system_clock::now();
    auto t = system_clock::to_time_t(now);
    std::tm gmt{};
#if defined(_WIN32)
    gmtime_s(&gmt, &t);
#else
    gmtime_r(&t, &gmt);
#endif
    char bufTs[32]{};
    char bufD[16]{};
    // Use strftime to avoid manual snprintf size calculations (eliminates truncation warnings)
    if (std::strftime(bufTs, sizeof(bufTs), "%Y%m%dT%H%M%SZ", &gmt) == 0) {
        return {};
    }
    if (std::strftime(bufD, sizeof(bufD), "%Y%m%d", &gmt) == 0) {
        if (outShortDate) {
            *outShortDate = {};
        }
    } else if (outShortDate) {
        *outShortDate = bufD;
    }
    return std::string(bufTs);
}

Result<std::array<std::uint8_t, 32>> hmacSha256Bytes(std::span<const std::uint8_t> key,
                                                     std::string_view data) {
    return yams::crypto::hmacSha256(
        key, std::span<const std::uint8_t>(reinterpret_cast<const std::uint8_t*>(data.data()),
                                           data.size()));
}

Result<std::string> sha256Hex(std::string_view data) {
    auto digest = yams::crypto::sha256Raw(data);
    if (!digest) {
        return digest.error();
    }
    return yams::crypto::hexEncode(digest.value());
}

} // namespace

Result<curl_slist*>
S3Signer::signRequest(CURL* curl, const BackendConfig& config, const std::string& method,
                      const std::string& url, std::span<const std::byte> payload,
                      const std::vector<std::pair<std::string, std::string>>& extraHeaders) {
    (void)curl; // curl is not needed to compute headers, kept for API parity

    // Resolve credentials
    std::string accessKey;
    std::string secretKey;
    yams::crypto::ScopedCleanse secretKeyGuard(secretKey);
    std::string sessionToken;
    yams::crypto::ScopedCleanse sessionTokenGuard(sessionToken);

    if (auto it = config.credentials.find("access_key"); it != config.credentials.end()) {
        accessKey = it->second;
    }
    if (auto it = config.credentials.find("secret_key"); it != config.credentials.end()) {
        secretKey = it->second;
    }
    if (auto it = config.credentials.find("session_token"); it != config.credentials.end()) {
        sessionToken = it->second;
    }

    if (accessKey.empty() || secretKey.empty()) {
        // NOLINTNEXTLINE(concurrency-mt-unsafe): read-only AWS credential fallback, allowlisted.
        const char* ak = std::getenv("AWS_ACCESS_KEY_ID");
        // NOLINTNEXTLINE(concurrency-mt-unsafe): read-only AWS credential fallback, allowlisted.
        const char* sk = std::getenv("AWS_SECRET_ACCESS_KEY");
        // NOLINTNEXTLINE(concurrency-mt-unsafe): read-only AWS credential fallback, allowlisted.
        const char* st = std::getenv("AWS_SESSION_TOKEN");
        if (ak)
            accessKey = ak;
        if (sk)
            secretKey = sk;
        if (st)
            sessionToken = st;
    }

    accessKey = trimWhitespace(std::move(accessKey));
    secretKey = trimWhitespace(std::move(secretKey));
    sessionToken = trimWhitespace(std::move(sessionToken));

    ParsedUrl pu = parseUrl(url);

    if (isCloudflareR2EndpointHost(pu.host) && looksLikeCloudflareApiBearerToken(accessKey)) {
        return Result<curl_slist*>(
            Error{ErrorCode::InvalidArgument,
                  "S3 access key appears to be a Cloudflare API bearer token. Use R2 S3 "
                  "access key/secret credentials, or configure storage.s3.r2.auth_mode='"
                  "temp_credentials' with storage.s3.r2.api_token."});
    }

    if (accessKey.empty() || secretKey.empty()) {
        return Result<curl_slist*>(Error{ErrorCode::PermissionDenied, "Missing S3 credentials"});
    }

    // Determine region and service
    std::string region = trimWhitespace(config.region);
    if (region.empty()) {
        region = "us-east-1";
    }
    if (region == "auto" && pu.host.find("r2.cloudflarestorage.com") == std::string::npos) {
        region = "us-east-1"; // fallback
    }
    if (config.region.empty() && pu.host.find("r2.cloudflarestorage.com") != std::string::npos) {
        region = "auto"; // Cloudflare R2 default
    }
    const std::string service = "s3";

    // Hash payload
    std::string payloadHex;
    if (payload.size() == 0) {
        // SHA256 of empty string
        payloadHex = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    } else {
        auto payloadHexRes = sha256Hex(
            std::string_view(reinterpret_cast<const char*>(payload.data()), payload.size()));
        if (!payloadHexRes) {
            return payloadHexRes.error();
        }
        payloadHex = std::move(payloadHexRes.value());
    }

    // Prepare dates
    std::string ymd;
    std::string amzDate = formatAmzDate(&ymd);

    // Canonical request
    // Canonical URI must be the absolute path exactly as it will appear on the wire. Callers
    // (the S3 plugin's buildObjectUrl) already RFC3986-encode the path, so re-encoding here would
    // double-encode '%' (e.g. a key containing '%2F' becomes '%252F' on the wire, which must stay
    // '%252F' in the canonical URI). MinIO and AWS SDKs sign the encoded path verbatim; a
    // re-encoded canonical URI produces SignatureDoesNotMatch (HTTP 403) for encoded keys.
    std::string canonicalURI = pu.path;
    // Canonical query (assume none or already encoded → sort if present)
    std::string canonicalQuery;
    if (!pu.query.empty()) {
        // Minimal: keep as-is; proper implementation should split, encode and sort.
        canonicalQuery = pu.query;
    }

    // Headers (canonical set)
    std::vector<std::pair<std::string, std::string>> hdrs;
    hdrs.emplace_back("host", toLower(pu.host));
    hdrs.emplace_back("x-amz-content-sha256", payloadHex);
    hdrs.emplace_back("x-amz-date", amzDate);
    if (!sessionToken.empty())
        hdrs.emplace_back("x-amz-security-token", sessionToken);
    // Add caller-provided headers to be signed (lowercased names, trimmed values)
    for (auto [name, value] : extraHeaders) {
        std::string lname = toLower(std::move(name));
        // Trim value
        auto start = value.find_first_not_of(" \t\r\n");
        auto end = value.find_last_not_of(" \t\r\n");
        std::string tval =
            (start == std::string::npos ? std::string() : value.substr(start, end - start + 1));
        hdrs.emplace_back(std::move(lname), std::move(tval));
    }
    std::sort(hdrs.begin(), hdrs.end(), [](auto& a, auto& b) { return a.first < b.first; });

    std::ostringstream canonicalHeaders;
    std::ostringstream signedHeaders;
    for (size_t i = 0; i < hdrs.size(); ++i) {
        canonicalHeaders << hdrs[i].first << ':' << hdrs[i].second << "\n";
        signedHeaders << hdrs[i].first;
        if (i + 1 < hdrs.size())
            signedHeaders << ';';
    }

    std::ostringstream cr;
    cr << method << "\n"
       << canonicalURI << "\n"
       << canonicalQuery << "\n"
       << canonicalHeaders.str() << "\n"
       << signedHeaders.str() << "\n"
       << payloadHex;
    std::string canonicalRequest = cr.str();

    auto canonicalRequestHashRes = sha256Hex(canonicalRequest);
    if (!canonicalRequestHashRes) {
        return canonicalRequestHashRes.error();
    }
    const std::string& canonicalRequestHash = canonicalRequestHashRes.value();

    // String to sign
    std::ostringstream sts;
    sts << "AWS4-HMAC-SHA256\n"
        << amzDate << "\n"
        << ymd << '/' << region << '/' << service << "/aws4_request\n"
        << canonicalRequestHash;
    std::string stringToSign = sts.str();

    // Derive signing key
    std::string kSecret = "AWS4" + secretKey;
    yams::crypto::ScopedCleanse kSecretGuard(kSecret);
    auto kDateRes =
        hmacSha256Bytes(std::span<const std::uint8_t>(
                            reinterpret_cast<const std::uint8_t*>(kSecret.data()), kSecret.size()),
                        ymd);
    if (!kDateRes) {
        return kDateRes.error();
    }
    auto kDate = kDateRes.value();
    yams::crypto::ScopedCleanse kDateGuard(kDate);

    auto kRegionRes = hmacSha256Bytes(kDate, region);
    if (!kRegionRes) {
        return kRegionRes.error();
    }
    auto kRegion = kRegionRes.value();
    yams::crypto::ScopedCleanse kRegionGuard(kRegion);

    auto kServiceRes = hmacSha256Bytes(kRegion, service);
    if (!kServiceRes) {
        return kServiceRes.error();
    }
    auto kService = kServiceRes.value();
    yams::crypto::ScopedCleanse kServiceGuard(kService);

    auto kSigningRes = hmacSha256Bytes(kService, std::string_view("aws4_request"));
    if (!kSigningRes) {
        return kSigningRes.error();
    }
    auto kSigning = kSigningRes.value();
    yams::crypto::ScopedCleanse kSigningGuard(kSigning);

    auto sigRes = hmacSha256Bytes(kSigning, stringToSign);
    if (!sigRes) {
        return sigRes.error();
    }
    std::string signature = yams::crypto::hexEncode(sigRes.value());

    // Authorization header
    std::ostringstream auth;
    auth << "AWS4-HMAC-SHA256 Credential=" << accessKey << '/' << ymd << '/' << region << '/'
         << service << "/aws4_request, SignedHeaders=" << signedHeaders.str()
         << ", Signature=" << signature;

    // Build header list
    struct curl_slist* headers = nullptr;
    std::string hostHdr = "Host: " + pu.host;
    headers = curl_slist_append(headers, hostHdr.c_str());
    std::string dateHdr = "x-amz-date: " + amzDate;
    headers = curl_slist_append(headers, dateHdr.c_str());
    std::string hashHdr = "x-amz-content-sha256: " + payloadHex;
    headers = curl_slist_append(headers, hashHdr.c_str());
    if (!sessionToken.empty()) {
        std::string tokHdr = "x-amz-security-token: " + sessionToken;
        headers = curl_slist_append(headers, tokHdr.c_str());
    }
    // Append signed extras exactly as provided (assumed canonicalized already)
    for (const auto& kv : extraHeaders) {
        std::string line = kv.first + ": " + kv.second;
        headers = curl_slist_append(headers, line.c_str());
    }
    std::string authHdr = "Authorization: " + auth.str();
    headers = curl_slist_append(headers, authHdr.c_str());

    return headers;
}

} // namespace yams::storage
