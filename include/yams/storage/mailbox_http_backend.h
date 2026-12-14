// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <future>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <yams/storage/storage_backend.h>

namespace yams::storage {

/// Lightweight HTTP/S3 object storage backend built on libcurl + OpenSSL EVP/HMAC.
/// Supports both Briar-style Bearer-authenticated mailbox HTTP servers and S3-compatible
/// object stores (AWS S3, Cloudflare R2, MinIO) with AWS SigV4 signing and ListObjectsV2.
class MailboxHttpBackend final : public IStorageBackend {
public:
    enum class Mode : std::uint8_t {
        BearerHttp,
        S3SigV4,
    };

    struct Config {
        Mode mode{Mode::S3SigV4};
        std::string endpoint; // e.g. "https://mailbox.example" or "http://127.0.0.1:9000"
        std::string bucket;   // S3 bucket name (unused in BearerHttp mode)
        std::string region{"us-east-1"};
        std::string accessKey; // S3 access key (unused in BearerHttp mode)
        std::string secretKey; // S3 secret key or Bearer token
        long timeoutMs{15000};
        std::size_t maxResponseBodyBytes{64 * 1024 * 1024};
        std::size_t maxResponseHeaderBytes{64 * 1024};
    };

    struct ObjectHead {
        bool exists{false};
        std::uint64_t contentLength{0};
        std::string etag;
    };

    struct ConditionalRetrieveResult {
        bool notModified{false};
        std::vector<std::byte> data;
        std::string etag;
    };

    struct SigV4SignedRequest {
        std::string canonicalUri;
        std::string canonicalQuery;
        std::string canonicalRequest;
        std::string stringToSign;
        std::string signature;
        std::string authorizationHeader;
        std::string payloadHash;
        std::string host;
    };

    MailboxHttpBackend();
    explicit MailboxHttpBackend(Config config);
    ~MailboxHttpBackend() override;

    MailboxHttpBackend(const MailboxHttpBackend&) = delete;
    MailboxHttpBackend& operator=(const MailboxHttpBackend&) = delete;

    // IStorageBackend interface
    Result<void> initialize(const BackendConfig& config) override;
    Result<void> store(std::string_view key, std::span<const std::byte> data) override;
    Result<std::vector<std::byte>> retrieve(std::string_view key) const override;
    Result<bool> exists(std::string_view key) const override;
    Result<void> remove(std::string_view key) override;
    Result<std::vector<std::string>> list(std::string_view prefix = "") const override;
    Result<ObjectListPage> listPage(std::string_view prefix, std::optional<std::string_view> cursor,
                                    std::size_t limit) const override;
    Result<::yams::StorageStats> getStats() const override;

    std::future<Result<void>> storeAsync(std::string_view key,
                                         std::span<const std::byte> data) override;
    std::future<Result<std::vector<std::byte>>> retrieveAsync(std::string_view key) const override;

    std::string getType() const override;
    bool isRemote() const override { return true; }
    Result<void> flush() override { return {}; }
    void requestCancel() noexcept override;
    void resetCancel() noexcept override;

    // Extended HTTP/Bearer helpers
    Result<ObjectHead> headObject(std::string_view key) const;
    Result<ConditionalRetrieveResult> retrieveIfModified(std::string_view key,
                                                         std::string_view ifNoneMatchEtag) const;

    // Pure helpers exposed for deterministic unit testing
    static Result<SigV4SignedRequest> signSigV4Request(
        std::string_view method, std::string_view canonicalUri,
        std::vector<std::pair<std::string, std::string>> queryParams, std::string_view host,
        std::span<const std::byte> payload, std::string_view region, std::string_view accessKey,
        std::string_view secretKey, std::string_view amzDate, std::string_view dateStamp);

    static Result<ObjectListPage> parseListObjectsV2Xml(std::string_view xml);

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace yams::storage
