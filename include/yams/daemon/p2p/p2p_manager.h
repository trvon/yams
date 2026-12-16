// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

// pi-lens-ignore: fatal error
#include <yams/core/types.h>
// pi-lens-ignore: fatal error
#include <yams/daemon/components/test_hooks.h>
#include <yams/daemon/p2p/multi_corpus_router.h>
#include <yams/daemon/p2p/p2p_admission.h>
#include <yams/daemon/p2p/peer_registry.h>

#include <nlohmann/json.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace yams::memory_sync {
class MemorySyncService;
}

namespace yams::daemon::p2p {

constexpr auto kP2pMaxReconnectInterval = std::chrono::minutes(5);

enum class P2pRoleMode : std::uint8_t {
    Hub = 0,        ///< Binds a listener for inbound peers and initiates outbound reconnects.
    ClientOnly = 1, ///< Never binds a listening socket; outbound sync only.
};

struct P2pConnectionSpec {
    std::string host;
    std::uint16_t port{0};
    std::optional<std::string> corpusId;
    std::optional<std::uint64_t> corpusEpoch;
    std::optional<std::string> peerPin;
    bool remember{true};

    [[nodiscard]] std::string endpoint() const;
};

/// Parse `host:port` or `yams://host:port` with optional corpus, epoch, pin,
/// and remember query parameters. Bracketed IPv6 is supported.
Result<P2pConnectionSpec> parseP2pConnectionString(std::string_view connectionString);

struct P2pManagerOptions {
    std::string nodeId;
    std::string corpusId;
    std::uint64_t corpusEpoch{0};
    std::string privateKeyPem;
    std::filesystem::path databasePath;
    std::string listenHost{"127.0.0.1"};
    std::uint16_t listenPort{0};
    bool allowFirstContact{false};
    std::size_t maxPeers{1024};
    std::chrono::milliseconds reconnectInterval{std::chrono::seconds(5)};
    std::chrono::milliseconds timeout{std::chrono::seconds(10)};
    std::chrono::milliseconds sessionTimeout{std::chrono::seconds(30)};
    P2pRoleMode roleMode{P2pRoleMode::Hub};
    bool clientOnly{false};   ///< Convenience alias; true forces P2pRoleMode::ClientOnly.
    bool onDeviceOnly{false}; ///< Hard-blocks all outbound connections when true.
    /// Optional admission gate checked before outbound reconnect/sync work.
    /// Unset defaults to allow-all.
    P2pAdmissionCallback canAdmitWork{};
    /// Optional admission gate forwarded to the inbound P2pListener (Hub mode only).
    /// Unset defaults to allow-all.
    P2pAdmissionCallback canAdmitInbound{};
    /// Optional cancellation check invoked before opening any outbound socket.
    std::function<bool()> isCancelled{};
    /// Optional atomic cancellation signal propagated into inbound query contexts
    /// (for example SearchExecutionContext::cancellationSignal).
    std::shared_ptr<const std::atomic<bool>> cancellationSignal{};
    /// Optional multi-corpus router for per-ring routing, role gating, and tombstone policy.
    /// Null preserves single-corpus legacy behavior.
    std::shared_ptr<MultiCorpusRouter> multiCorpusRouter;
    /// Optional read-only remote query callbacks for `mode: "query"` inbound sessions.
    std::function<Result<nlohmann::json>(const nlohmann::json& req, const P2pQueryContext& context)>
        onRemoteSearch{};
    std::function<Result<std::pair<nlohmann::json, std::vector<std::byte>>>(
        const nlohmann::json& req, const P2pQueryContext& context)>
        onRemoteFetch{};
};

struct P2pLocalIdentity {
    std::string nodeId;
    std::string spkiPin;
};

struct P2pSyncResult {
    std::string peerNodeId;
    std::string peerPin;
    std::size_t deltasSent{0};
    std::size_t deltasReceived{0};
    std::size_t merged{0};
    std::size_t quarantined{0};
};

/// Outcome of inbound sessions this manager accepted, for status and diagnostics.
struct P2pInboundStats {
    std::uint64_t sessions{0};
    std::uint64_t failures{0};
    std::string lastFailureStage; ///< transport, handshake, peer_history, delta_exchange, ...
    std::string lastFailure;
    std::uint64_t lastFailureUnixMs{0};
};

/// Outcome of sessions this manager initiated (explicit connects and reconnects). A failed
/// session is aborted and retried; it never quarantines on its own.
struct P2pOutboundStats {
    std::uint64_t sessions{0};
    std::uint64_t failures{0};
    std::string lastFailure; ///< "<peer node id>: <error>"
    std::uint64_t lastFailureUnixMs{0};
};

class P2pManager {
public:
    static Result<std::unique_ptr<P2pManager>> create(P2pManagerOptions options,
                                                      memory_sync::MemorySyncService& service);
    ~P2pManager();

    P2pManager(const P2pManager&) = delete;
    P2pManager& operator=(const P2pManager&) = delete;

    Result<void> start();
    void stop() noexcept;
    [[nodiscard]] bool started() const noexcept;
    [[nodiscard]] bool isListening() const noexcept;
    [[nodiscard]] std::uint16_t boundPort() const noexcept;
    [[nodiscard]] P2pRoleMode roleMode() const noexcept;
    [[nodiscard]] bool onDeviceOnly() const noexcept;
    void setOnDeviceOnly(bool enabled) noexcept;

    Result<P2pSyncResult> connect(std::string_view connectionString);
    Result<P2pSyncResult> syncWithPeerOnce(std::string_view connectionString);
    Result<std::vector<P2pSyncResult>> syncAllPeersOnce();
    Result<void> disconnect(std::string_view nodeId);
    Result<void> enrollPeer(std::string_view nodeId, std::string_view spkiPin);
    Result<void> forget(std::string_view nodeId);
    Result<P2pLocalIdentity> localIdentity() const;
    Result<std::vector<PeerRegistryRecord>> peers() const;
    [[nodiscard]] P2pInboundStats inboundStats() const;
    [[nodiscard]] P2pOutboundStats outboundStats() const;

    /// Route an inbound sync envelope through the attached MultiCorpusRouter (if any).
    /// Returns RouteDisposition::Dispatched in single-corpus legacy mode when no router is set.
    Result<RouteDisposition> routeInboundEnvelope(const InboundSyncEnvelope& envelope) const;

    /// Returns whether a local tombstone for `corpusId` should be propagated to peers.
    /// Returns true in single-corpus legacy mode when no router is set.
    [[nodiscard]] bool shouldPropagateTombstone(std::string_view corpusId) const;

#if YAMS_DAEMON_TEST_HOOKS_ENABLED
    /// Inject a reconnect-loop action for deterministic thread-boundary tests.
    YAMS_DAEMON_TEST_HOOK static void testing_setReconnectLoopHook(std::function<void()> hook);
#endif

private:
    class Impl;
    explicit P2pManager(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

} // namespace yams::daemon::p2p
