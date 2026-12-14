// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <yams/core/types.h>
#include <yams/storage/storage_backend.h>

namespace yams::storage {

inline constexpr std::size_t kMaxMailboxKeyBytes = 1024;
inline constexpr std::size_t kDefaultMailboxListLimit = 1000;
inline constexpr std::size_t kMaxMailboxListLimit = 1000;

/// Role resolved from a presented capability token.
enum class MailboxRole {
    None,
    Reader,
    Writer,
    Owner,
};

/// Registration parameters for a single capability-scoped mailbox.
/// Plaintext tokens are never stored; callers pass lowercase hex SHA-256 hashes.
struct MailboxConfig {
    std::string mailboxId;
    std::string readTokenSha256Hex;
    std::string writeTokenSha256Hex;
    std::string ownerTokenSha256Hex;
    std::uint64_t maxQuotaBytes{64ULL * 1024ULL * 1024ULL};
};

/// Per-mailbox quota usage snapshot.
struct MailboxQuotaStats {
    std::uint64_t usedBytes{0};
    std::uint64_t maxQuotaBytes{0};
    std::size_t objectCount{0};
};

/// Transport-agnostic HTTP request handled by MailboxService.
struct MailboxHttpRequest {
    std::string method;
    std::string target;
    std::unordered_map<std::string, std::string> headers;
    std::vector<std::byte> body;
};

/// Transport-agnostic HTTP response produced by MailboxService.
struct MailboxHttpResponse {
    int statusCode{200};
    std::string reasonPhrase{"OK"};
    std::unordered_map<std::string, std::string> headers;
    std::vector<std::byte> body;
};

/// Pure request-handler core for the self-hosted capability-token HTTP mailbox.
///
/// Enforces:
/// - SHA-256 hashed capability tokens with constant-time comparison (404 on mismatch/missing)
/// - Role separation: Reader (GET/HEAD/list), Writer (+PUT immutable index/*, blob/* and mutable
///   control keys head, checkpoint/*, ack/*), Owner (+DELETE, POST /<mbox>/_rotate)
/// - Byte quota accounting per mailbox (507 Insufficient Storage before writing)
/// - SHA-256 ETag generation and If-None-Match -> 304 Not Modified
/// - Strict path traversal and key length validation (400 Bad Request)
class MailboxService {
public:
    explicit MailboxService(std::shared_ptr<IStorageBackend> backend);
    ~MailboxService();

    MailboxService(const MailboxService&) = delete;
    MailboxService& operator=(const MailboxService&) = delete;

    /// Compute lowercase hex SHA-256 of a raw capability token.
    static std::string hashToken(std::string_view plaintextToken);

    /// Register a mailbox with pre-hashed capability tokens and quota cap.
    /// Existing objects in the backing store under `<mailboxId>/` are indexed for quota/ETag state.
    Result<void> registerMailbox(MailboxConfig config);

    /// Remove a mailbox registration from memory (does not delete underlying objects).
    Result<void> unregisterMailbox(std::string_view mailboxId);

    /// Inspect current byte quota usage for a registered mailbox.
    Result<MailboxQuotaStats> getQuotaStats(std::string_view mailboxId) const;

    /// Lightweight pre-body authentication check over target and headers.
    /// Returns an HTTP error response (400/404) if target/auth is invalid, or std::nullopt
    /// when the request is authenticated and body reading may proceed.
    [[nodiscard]] std::optional<MailboxHttpResponse>
    authenticateRequestHeaders(const MailboxHttpRequest& request) const;

    /// Dispatch a single HTTP request against registered mailboxes.
    MailboxHttpResponse handleRequest(const MailboxHttpRequest& request);

private:
    struct MailboxEntry;

    std::shared_ptr<IStorageBackend> backend_;
    mutable std::mutex mutex_;
    std::unordered_map<std::string, std::shared_ptr<MailboxEntry>> mailboxes_;

    MailboxHttpResponse handleList(MailboxEntry& entry, std::string_view query);
    MailboxHttpResponse handleGetOrHead(MailboxEntry& entry, std::string_view key, bool headOnly,
                                        std::optional<std::string_view> ifNoneMatch);
    MailboxHttpResponse handlePut(MailboxEntry& entry, std::string_view key,
                                  const std::vector<std::byte>& body);
    MailboxHttpResponse handleDelete(MailboxEntry& entry, std::string_view key);
    MailboxHttpResponse handleRotate(MailboxEntry& entry, const std::vector<std::byte>& body);
};

using MailboxRouter = MailboxService;

/// Configuration for the optional loopback/TCP HTTP/1.1 listener.
struct MailboxHttpServerConfig {
    std::string bindAddress{"127.0.0.1"};
    std::uint16_t port{0}; // 0 binds an ephemeral port
    std::size_t maxRequestBodyBytes{16ULL * 1024ULL * 1024ULL};
    std::size_t maxHeaderBytes{16ULL * 1024ULL};
    std::size_t maxConcurrentConnections{128};
    std::uint32_t connectionTimeoutSeconds{30};
};

/// Thin Boost.Asio HTTP/1.1 TCP listener forwarding requests to a MailboxService.
class MailboxHttpServer {
public:
    explicit MailboxHttpServer(std::shared_ptr<MailboxService> service,
                               MailboxHttpServerConfig config = {});
    ~MailboxHttpServer();

    MailboxHttpServer(const MailboxHttpServer&) = delete;
    MailboxHttpServer& operator=(const MailboxHttpServer&) = delete;

    /// Bind, listen, and spawn the server I/O thread.
    Result<void> start();

    /// Stop accepting new connections, shut down I/O, and join the worker thread.
    void stop();

    [[nodiscard]] bool isRunning() const noexcept;
    [[nodiscard]] std::uint16_t port() const noexcept;
    [[nodiscard]] std::size_t activeConnections() const noexcept;
    [[nodiscard]] std::string baseUrl() const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

} // namespace yams::storage
