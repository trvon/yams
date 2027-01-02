/*
 * http_adapter_curl.cpp
 *
 * Notes
 * - Provides minimal probe() and fetchRange() implementations using libcurl easy API.
 * - Honors timeout, TLS verify/CA, proxy, headers, redirects, and Range.
 * - Emits basic progress callbacks and supports cooperative cancellation.
 * - Designed as a stub/MVP: no parallel ranges here; higher-level manager will orchestrate.
 *
 * Build
 * - Linked via yams::curl (alias of CURL::libcurl).
 * - Depends on spdlog for logging.
 */

#include <yams/common/string_utils.h>
#include <yams/downloader/downloader.hpp>
#include <yams/downloader/url_validation.hpp>

#include <spdlog/spdlog.h>
#include <curl/curl.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <cstddef>
#include <filesystem>
#include <mutex>
#include <optional>
#include <span>
#include <string_view>

namespace yams::downloader {

// Map CURLcode to Error
static Error makeCurlError(CURLcode code, std::string_view where) {
    Error err;
    err.message = std::string(where) + ": " + curl_easy_strerror(code);
    switch (code) {
        case CURLE_OK:
            err.code = ErrorCode::None;
            break;
        case CURLE_OPERATION_TIMEDOUT:
            err.code = ErrorCode::Timeout;
            break;
        case CURLE_SSL_CONNECT_ERROR:
        case CURLE_PEER_FAILED_VERIFICATION:
        /* CURLE_SSL_CACERT is an alias of CURLE_PEER_FAILED_VERIFICATION in newer libcurl */
        /* case CURLE_SSL_CACERT: intentionally omitted to avoid duplicate case */
        case CURLE_SSL_CACERT_BADFILE:
        case CURLE_SSL_CERTPROBLEM:
        case CURLE_SSL_CIPHER:
        case CURLE_SSL_ISSUER_ERROR:
            err.code = ErrorCode::TlsVerificationFailed;
            break;
        case CURLE_COULDNT_RESOLVE_HOST:
        case CURLE_COULDNT_CONNECT:
        case CURLE_RECV_ERROR:
        case CURLE_SEND_ERROR:
        case CURLE_GOT_NOTHING:
            err.code = ErrorCode::NetworkError;
            break;
        case CURLE_TOO_MANY_REDIRECTS:
            err.code = ErrorCode::PolicyViolation;
            break;
        default:
            err.code = ErrorCode::Unknown;
            break;
    }
    return err;
}

// Header parser context
struct HeaderParseContext {
    bool acceptRangesBytes{false};
    std::optional<std::uint64_t> contentLength{};
    std::optional<std::string> etag;
    std::optional<std::string> lastModified;
    std::optional<std::string> contentType;
    std::optional<std::string> suggestedFilename;
};

// CURL header callback
static size_t header_cb(char* buffer, size_t size, size_t nitems, void* userdata) {
    const size_t total = size * nitems;
    if (total == 0 || userdata == nullptr)
        return 0;

    auto* ctx = static_cast<HeaderParseContext*>(userdata);
    std::string_view line(buffer, total);

    // Strip CRLF
    if (!line.empty() && (line.back() == '\r' || line.back() == '\n')) {
        while (!line.empty() && (line.back() == '\r' || line.back() == '\n')) {
            line.remove_suffix(1);
        }
    }

    // We expect "Key: Value"
    auto colon = line.find(':');
    if (colon == std::string_view::npos)
        return total;

    auto key = yams::common::asciiToLowerCopy(yams::common::trimCopy(line.substr(0, colon)));
    auto val = yams::common::trimCopy(line.substr(colon + 1));

    if (key == "accept-ranges") {
        if (yams::common::asciiToLowerCopy(val) == "bytes") {
            ctx->acceptRangesBytes = true;
        }
    } else if (key == "content-length") {
        // Parse uint64 content length (portable implementation)
        auto sv = yams::common::trimCopy(val);
        if (!sv.empty()) {
            try {
                std::uint64_t tmp = std::stoull(sv);
                ctx->contentLength = tmp;
            } catch (const std::exception& ex) {
                spdlog::debug("Ignoring invalid Content-Length header '{}': {}", sv, ex.what());
                // Invalid content-length, ignore
            }
        }
    } else if (key == "etag") {
        // Strip surrounding quotes if present
        auto v = yams::common::trimCopy(val);
        if (v.size() >= 2 &&
            ((v.front() == '"' && v.back() == '"') || (v.front() == '\'' && v.back() == '\''))) {
            v = v.substr(1, v.size() - 2);
        }
        ctx->etag = std::move(v);
    } else if (key == "last-modified") {
        ctx->lastModified = yams::common::trimCopy(val);
    } else if (key == "content-type") {
        ctx->contentType = yams::common::trimCopy(val);
    } else if (key == "content-disposition") {
        if (auto sanitized = parseContentDispositionFilename(val); sanitized) {
            ctx->suggestedFilename = std::move(*sanitized);
        }
    }

    return total;
}

// Write sink context for fetchRange
struct WriteContext {
    std::function<Expected<void>(std::span<const std::byte>)> sink;
    ProgressCallback onProgress;
    ShouldCancel shouldCancel;
    std::uint64_t downloaded{0};
    std::optional<std::uint64_t> total{};
    bool cancelRequested{false};
};

// CURL write callback
static size_t write_cb(char* ptr, size_t size, size_t nmemb, void* userdata) {
    const size_t total = size * nmemb;
    if (userdata == nullptr)
        return 0;

    auto* ctx = static_cast<WriteContext*>(userdata);
    if (total == 0)
        return 0;

    if (ctx->shouldCancel && ctx->shouldCancel()) {
        ctx->cancelRequested = true;
        return 0; // signal error to curl => CURLE_WRITE_ERROR
    }

    std::span<const std::byte> bytes{reinterpret_cast<const std::byte*>(ptr), total};
    auto r = ctx->sink ? ctx->sink(bytes)
                       : Expected<void>{Error{ErrorCode::IoError, "No sink provided"}};
    if (!r.ok()) {
        // Abort transfer
        return 0;
    }

    ctx->downloaded += static_cast<std::uint64_t>(total);
    if (ctx->onProgress) {
        ProgressEvent ev;
        ev.url = ""; // filled by caller if desired
        ev.downloadedBytes = ctx->downloaded;
        ev.totalBytes = ctx->total;
        if (ctx->total && *ctx->total > 0) {
            ev.percentage =
                static_cast<float>((static_cast<long double>(ctx->downloaded) * 100.0L) /
                                   static_cast<long double>(*ctx->total));
        }
        ev.stage = ProgressStage::Downloading;
        ctx->onProgress(ev);
    }

    return total;
}

// Discard callback for probe() GET Range 0-0 fallback so body bytes never write to stdout.
static size_t discard_write_cb(char*, size_t size, size_t nmemb, void*) {
    return size * nmemb;
}

// Helper to map url_validation error into downloader::Error.
static Error toDownloaderValidationError(const yams::Error& err) {
    const ErrorCode code = (err.code == yams::ErrorCode::PermissionDenied)
                               ? ErrorCode::PolicyViolation
                               : ErrorCode::InvalidArgument;
    return Error{code, err.message};
}

// Helper to validate and build curl_slist from headers (fail-closed against CRLF injection).
static Expected<curl_slist*> build_header_list(const std::vector<Header>& headers) {
    curl_slist* list = nullptr;
    for (const auto& h : headers) {
        auto vr = validateHttpHeader(h.name, h.value);
        if (!vr) {
            if (list) {
                curl_slist_free_all(list);
            }
            return Error{ErrorCode::InvalidArgument, vr.error().message};
        }
        std::string line = h.name;
        line.append(": ");
        line.append(h.value);
        curl_slist* next = curl_slist_append(list, line.c_str());
        if (!next) {
            if (list) {
                curl_slist_free_all(list);
            }
            return Error{ErrorCode::Unknown, "curl_slist_append failed"};
        }
        list = next;
    }
    return list;
}

// libcurl embeds a CA bundle path when it is built, but its configure step skips the detection
// when cross-compiling. The macOS x86_64 release is cross-built on an arm64 runner, so its curl
// had no CA source and failed every TLS handshake. macOS ships its system roots as a PEM file;
// name it explicitly so verification does not depend on how curl was built.
std::span<const std::string_view> platformCaBundleCandidates() {
#ifdef __APPLE__
    static constexpr std::array<std::string_view, 1> kCandidates{"/etc/ssl/cert.pem"};
    return kCandidates;
#else
    return {};
#endif
}

// The CA bundle to pass as CURLOPT_CAINFO, or empty to keep libcurl's built-in default.
std::string resolveCaBundle(const TlsConfig& tls, std::span<const std::string_view> candidates) {
    if (!tls.caPath.empty()) {
        return tls.caPath;
    }
    if (tls.insecure) {
        return {};
    }
    for (const auto candidate : candidates) {
        std::error_code ec;
        if (std::filesystem::is_regular_file(std::filesystem::path(candidate), ec)) {
            return std::string(candidate);
        }
    }
    return {};
}

// Common CURL easy handle configuration
static void configure_common(CURL* curl, std::chrono::milliseconds timeout, const TlsConfig& tls,
                             const std::optional<std::string>& proxy, bool followRedirects) {
    // Timeouts
    curl_easy_setopt(curl, CURLOPT_TIMEOUT_MS, static_cast<long>(timeout.count()));
    curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT_MS,
                     static_cast<long>(std::min<long>(timeout.count(), 30000)));

    // Protocol containment: strictly http and https (blocks file://, gopher://, ftp://, etc.)
#if LIBCURL_VERSION_NUM >= 0x075500
    curl_easy_setopt(curl, CURLOPT_PROTOCOLS_STR, "http,https");
    curl_easy_setopt(curl, CURLOPT_REDIR_PROTOCOLS_STR, "http,https");
#else
    curl_easy_setopt(curl, CURLOPT_PROTOCOLS, CURLPROTO_HTTP | CURLPROTO_HTTPS);
    curl_easy_setopt(curl, CURLOPT_REDIR_PROTOCOLS, CURLPROTO_HTTP | CURLPROTO_HTTPS);
#endif

    // Redirects
    curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, followRedirects ? 1L : 0L);
    curl_easy_setopt(curl, CURLOPT_MAXREDIRS, 5L);

    // TLS
    curl_easy_setopt(curl, CURLOPT_USE_SSL, CURLUSESSL_ALL);
    curl_easy_setopt(curl, CURLOPT_SSL_VERIFYPEER, tls.insecure ? 0L : 1L);
    curl_easy_setopt(curl, CURLOPT_SSL_VERIFYHOST, tls.insecure ? 0L : 2L);
    // libcurl copies string options, so the temporary may go away after the call.
    if (const auto caBundle = resolveCaBundle(tls, platformCaBundleCandidates());
        !caBundle.empty()) {
        curl_easy_setopt(curl, CURLOPT_CAINFO, caBundle.c_str());
    }
#ifdef _WIN32
    // On Windows with OpenSSL backend, use native Windows CA store
    // CURLSSLOPT_NATIVE_CA tells libcurl to use the OS certificate store
    curl_easy_setopt(curl, CURLOPT_SSL_OPTIONS, CURLSSLOPT_NATIVE_CA);
#endif

    // Proxy
    if (proxy && !proxy->empty()) {
        curl_easy_setopt(curl, CURLOPT_PROXY, proxy->c_str());
    }

    // Robustness
    curl_easy_setopt(curl, CURLOPT_TCP_KEEPALIVE, 1L);
    curl_easy_setopt(curl, CURLOPT_TCP_KEEPIDLE, 30L);
    curl_easy_setopt(curl, CURLOPT_TCP_KEEPINTVL, 15L);
    curl_easy_setopt(curl, CURLOPT_HTTP_VERSION, CURL_HTTP_VERSION_2TLS);
}

class CurlHttpAdapter final : public IHttpAdapter {
public:
    CurlHttpAdapter() = default;
    ~CurlHttpAdapter() override = default;

    Expected<void> probe(std::string_view url, const std::vector<Header>& headers,
                         /*out*/ bool& resumeSupported,
                         /*out*/ std::optional<std::uint64_t>& contentLength,
                         /*out*/ std::optional<std::string>& etag,
                         /*out*/ std::optional<std::string>& lastModified,
                         /*out*/ std::optional<std::string>& contentType,
                         /*out*/ std::optional<std::string>& suggestedFilename,
                         const TlsConfig& tls, const std::optional<std::string>& proxy,
                         bool followRedirects, std::chrono::milliseconds timeout) override {
        resumeSupported = false;
        contentLength.reset();

        if (auto urlCheck = parseAndValidateDownloadUrl(url); !urlCheck) {
            return toDownloaderValidationError(urlCheck.error());
        }

        auto listRes = build_header_list(headers);
        if (!listRes.ok()) {
            return listRes.error();
        }
        curl_slist* list = listRes.value();

        CURL* curl = curl_easy_init();
        if (!curl) {
            if (list)
                curl_slist_free_all(list);
            return Error{ErrorCode::Unknown, "curl_easy_init failed"};
        }

        HeaderParseContext hctx{};

        curl_easy_setopt(curl, CURLOPT_URL, std::string(url).c_str());
        curl_easy_setopt(curl, CURLOPT_NOBODY, 1L);
        curl_easy_setopt(curl, CURLOPT_HTTPGET, 0L);
        curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, header_cb);
        curl_easy_setopt(curl, CURLOPT_HEADERDATA, &hctx);
        curl_easy_setopt(curl, CURLOPT_HTTPHEADER, list);

        configure_common(curl, timeout, tls, proxy, followRedirects);

        CURLcode rc = curl_easy_perform(curl);

        // Log HTTP status for debugging (with redacted URL)
        long http_status = 0;
        curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &http_status);
        spdlog::debug("HTTP probe: url={}, CURLcode={} ({}), HTTP status={}", redactUrlForLog(url),
                      static_cast<int>(rc), curl_easy_strerror(rc), http_status);

        if (rc != CURLE_OK) {
            // Some servers reject HEAD; try GET range 0-0 as fallback
            spdlog::debug("HEAD probe failed ({}), attempting GET Range 0-0",
                          curl_easy_strerror(rc));
            curl_easy_setopt(curl, CURLOPT_NOBODY, 0L);
            curl_easy_setopt(curl, CURLOPT_HTTPGET, 1L);
            curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, discard_write_cb);
            curl_easy_setopt(curl, CURLOPT_WRITEDATA, nullptr);

            curl_slist* withRange = curl_slist_append(list, "Range: bytes=0-0");
            if (!withRange) {
                if (list)
                    curl_slist_free_all(list);
                curl_easy_cleanup(curl);
                return Error{ErrorCode::Unknown, "curl_slist_append failed"};
            }
            list = withRange;
            curl_easy_setopt(curl, CURLOPT_HTTPHEADER, list);
            rc = curl_easy_perform(curl);
            if (rc == CURLE_OK) {
                curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &http_status);
                // If 206, Range works; if 200, server ignored Range.
                if (http_status == 206) {
                    hctx.acceptRangesBytes = true;
                }
            }
            if (list)
                curl_slist_free_all(list);
            curl_easy_cleanup(curl);

            if (rc != CURLE_OK) {
                return makeCurlError(rc, "probe(GET range)");
            }
        } else {
            if (list)
                curl_slist_free_all(list);
            curl_easy_cleanup(curl);
        }

        resumeSupported = hctx.acceptRangesBytes;
        contentLength = hctx.contentLength;
        etag = hctx.etag;
        lastModified = hctx.lastModified;
        contentType = hctx.contentType;
        suggestedFilename = hctx.suggestedFilename;
        if (!followRedirects && http_status >= 300 && http_status < 400) {
            return Error{ErrorCode::PolicyViolation,
                         "Redirect blocked by policy during probe (follow_redirects=false)"};
        }
        if (hctx.etag) {
            spdlog::debug("HTTP probe captured ETag: {}", *hctx.etag);
        }
        if (hctx.lastModified) {
            spdlog::debug("HTTP probe captured Last-Modified: {}", *hctx.lastModified);
        }
        if (hctx.contentType) {
            spdlog::debug("HTTP probe captured Content-Type: {}", *hctx.contentType);
        }
        if (hctx.suggestedFilename) {
            spdlog::debug("HTTP probe suggested filename: {}", *hctx.suggestedFilename);
        }
        return Expected<void>{}; // success (no error)
    }

    Expected<void> fetchRange(std::string_view url, const std::vector<Header>& headers,
                              std::uint64_t offset, std::uint64_t size, const TlsConfig& tls,
                              const std::optional<std::string>& proxy,
                              std::chrono::milliseconds timeout,
                              const std::function<Expected<void>(std::span<const std::byte>)>& sink,
                              const ShouldCancel& shouldCancel, const ProgressCallback& onProgress,
                              bool followRedirects = true) override {
        if (auto urlCheck = parseAndValidateDownloadUrl(url); !urlCheck) {
            return toDownloaderValidationError(urlCheck.error());
        }

        auto listRes = build_header_list(headers);
        if (!listRes.ok()) {
            return listRes.error();
        }
        curl_slist* list = listRes.value();

        CURL* curl = curl_easy_init();
        if (!curl) {
            if (list)
                curl_slist_free_all(list);
            return Error{ErrorCode::Unknown, "curl_easy_init failed"};
        }

        // Build headers including Range
        std::string rangeHeader;
        if (size == 0) {
            // Open-ended range from offset
            rangeHeader = "Range: bytes=" + std::to_string(offset) + "-";
        } else {
            const auto last = offset + size - 1;
            rangeHeader = "Range: bytes=" + std::to_string(offset) + "-" + std::to_string(last);
        }
        curl_slist* withRange = curl_slist_append(list, rangeHeader.c_str());
        if (!withRange) {
            if (list)
                curl_slist_free_all(list);
            curl_easy_cleanup(curl);
            return Error{ErrorCode::Unknown, "curl_slist_append failed"};
        }
        list = withRange;

        // Set URL
        curl_easy_setopt(curl, CURLOPT_URL, std::string(url).c_str());

        // Method: GET
        curl_easy_setopt(curl, CURLOPT_HTTPGET, 1L);

        // Headers
        curl_easy_setopt(curl, CURLOPT_HTTPHEADER, list);

        // Progress context
        WriteContext wctx;
        wctx.sink = sink;
        wctx.onProgress = onProgress;
        wctx.shouldCancel = shouldCancel;

        // Set write callback
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_cb);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, &wctx);

        // Header capture for content length (to estimate total if possible)
        HeaderParseContext hctx{};
        curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, header_cb);
        curl_easy_setopt(curl, CURLOPT_HEADERDATA, &hctx);

        // Common config
        configure_common(curl, timeout, tls, proxy, followRedirects);

        // Initial progress (connecting)
        if (onProgress) {
            ProgressEvent ev;
            ev.url = std::string(url);
            ev.downloadedBytes = 0;
            ev.totalBytes = std::nullopt;
            ev.stage = ProgressStage::Connecting;
            onProgress(ev);
        }

        // Perform
        CURLcode rc = curl_easy_perform(curl);

        long http_status = 0;
        curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &http_status);

        if (list)
            curl_slist_free_all(list);
        curl_easy_cleanup(curl);

        if (wctx.cancelRequested) {
            // OperationCancelled, not PolicyViolation: callers (DownloadService) map only this
            // code to a cancellation, so anything else surfaced a user cancel as a network error.
            return Error{ErrorCode::OperationCancelled, "Transfer cancelled by user"};
        }
        if (rc != CURLE_OK) {
            return makeCurlError(rc, "fetchRange(GET)");
        }
        if (!followRedirects && http_status >= 300 && http_status < 400) {
            return Error{ErrorCode::PolicyViolation,
                         "Redirect blocked by policy during fetchRange (follow_redirects=false)"};
        }
        if (http_status >= 400) {
            return Error{ErrorCode::ServerError, "HTTP error " + std::to_string(http_status)};
        }

        // Log captured validators (if any) and emit final progress
        if (hctx.etag) {
            spdlog::debug("HTTP fetch captured ETag: {}", *hctx.etag);
        }
        if (hctx.lastModified) {
            spdlog::debug("HTTP fetch captured Last-Modified: {}", *hctx.lastModified);
        }
        if (onProgress) {
            ProgressEvent ev;
            ev.url = std::string(url);
            ev.downloadedBytes = wctx.downloaded;
            ev.totalBytes = hctx.contentLength; // may be std::nullopt
            if (ev.totalBytes && *ev.totalBytes > 0) {
                ev.percentage =
                    static_cast<float>((static_cast<long double>(wctx.downloaded) * 100.0L) /
                                       static_cast<long double>(*ev.totalBytes));
            }
            ev.stage = ProgressStage::Finalizing;
            onProgress(ev);
        }

        return Expected<void>{}; // success
    }
};

/// Factory (optional): provide a way for higher layers to create a CURL adapter.
/// The higher level can also construct CurlHttpAdapter directly if header is visible.
std::unique_ptr<IHttpAdapter> makeCurlHttpAdapter() {
    // Ensure libcurl is globally initialized (thread-safe, idempotent)
    static std::once_flag curlInitFlag;
    std::call_once(curlInitFlag, []() {
        curl_global_init(CURL_GLOBAL_ALL);
        spdlog::debug("libcurl global initialization complete");
    });
    return std::make_unique<CurlHttpAdapter>();
}

} // namespace yams::downloader
