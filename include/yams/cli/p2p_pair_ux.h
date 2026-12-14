// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors
#pragma once

#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <nlohmann/json.hpp>

#include <yams/core/types.h>
#include <yams/daemon/ipc/ipc_protocol.h>
#include <yams/memory_sync/sync_trust.h>

namespace yams::cli {

/// Parsed representation of a `yams://` pairing URI:
/// `yams://host:port?ring=<corpus>&epoch=<N>&node=<uuid>&pin=<spki>&wk=<pubkey>&tok=<token>&role=writer|reader[&mbox=<url>]`
struct PairingUri {
    std::string host;
    std::uint16_t port{0};
    std::string ring;
    std::uint64_t epoch{0};
    std::string nodeId;
    std::string spkiPin;
    std::string writerPubKey;
    std::string inviteToken;
    memory_sync::SyncRole role{memory_sync::SyncRole::Writer};
    std::string mailboxUrl;
};

/// Result of toggling `memory_sync.enabled` in `config.toml`.
struct MemorySyncToggleResult {
    bool previousEnabled{false};
    bool newEnabled{false};
    bool sectionCreated{false};
};

/// Snapshot of `[memory_sync]` settings read from `config.toml`.
struct MemorySyncConfigSummary {
    bool configExists{false};
    bool sectionPresent{false};
    bool enabled{false};
    std::string corpusId;
    std::uint64_t corpusEpoch{0};
    std::string nodeId;
    std::string listen;
    std::string transport;
    std::string mode;
    std::string writerAuthManifestPath;
    std::string identityKeyPath;
};

/// Parameters for minting a signed `yams-invite-v1:` pairing token.
struct SignedInviteRequest {
    static constexpr std::uint32_t kDefaultTtlSeconds = 1800;
    static constexpr std::uint32_t kMinTtlSeconds = 60;
    static constexpr std::uint32_t kMaxTtlSeconds = 86400;

    std::string corpusId;
    std::uint64_t epoch{0};
    memory_sync::SyncRole role{memory_sync::SyncRole::Writer};
    std::string inviterNodeId;
    std::uint32_t ttlSeconds{kDefaultTtlSeconds};
    std::filesystem::path writerAuthManifestPath;
    std::filesystem::path identityKeyPath;
};

/// Result of minting a signed `yams-invite-v1:` pairing token.
struct SignedInviteResult {
    std::string tokenString;
    std::string inviterPubKeyPem;
    std::int64_t expiresAtUnixSec{0};
};

enum class SyncHealthLevel : std::uint8_t {
    Disabled = 0,
    Healthy = 1,
    Warning = 2,
    Error = 3,
};

struct SyncDoctorInput {
    MemorySyncConfigSummary config;
    bool daemonReachable{false};
    std::string socketPath;
    std::optional<daemon::MemorySyncResponse> syncStatus;
    std::string rpcError;
};

struct SyncDoctorReport {
    SyncHealthLevel level{SyncHealthLevel::Disabled};
    std::string summary;
    std::vector<std::string> findings;
    std::vector<std::string> hints;
};

struct SyncStatusSummary {
    bool enabled{false};
    bool started{false};
    std::string oneLine;
    nlohmann::json json;
};

/// Pure C++ ISO/IEC 18004 byte-mode QR encoder (ECC Level L, Versions 1..22) rendered with
/// compact UTF-8 half-block characters (`▀`, `▄`, `█`, ` `) and a 4-module quiet zone.
[[nodiscard]] Result<std::string> renderTerminalQrUtf8(std::string_view payload);

/// Mint a signed `yams-invite-v1:` token using the local Ed25519 private key resolved from
/// `writerAuthManifestPath` (`local_key.private_key_path`) or `identityKeyPath`.
[[nodiscard]] Result<SignedInviteResult> mintSignedInviteToken(const SignedInviteRequest& request);

/// Build a canonical `yams://` pairing URI from validated fields.
[[nodiscard]] Result<std::string> buildPairingUri(const PairingUri& uri);

/// Parse and validate a `yams://` pairing URI.
[[nodiscard]] Result<PairingUri> parsePairingUri(std::string_view uri);

/// Convert a parsed pairing URI to the daemon's `MemorySyncOperation::Connect` URI format
/// (`yams://host:port?corpus=<ring>&epoch=<epoch>&pin=<pin>&remember=true`).
[[nodiscard]] Result<std::string> toDaemonConnectUri(const PairingUri& uri);

/// Derive a deterministic 6-digit SAS confirmation code ("000000".."999999").
/// Reuses `memory_sync::deriveConfirmationCode` when `uri.inviteToken` is a valid
/// `SyncInviteToken` and `localIdentity` is provided; otherwise computes a SHA-256
/// digest over the canonical pairing transcript.
[[nodiscard]] std::string derivePairingSas(const PairingUri& uri,
                                           std::string_view localIdentity = {});

/// Read `[memory_sync]` state from `configPath` without mutating the file.
[[nodiscard]] MemorySyncConfigSummary
readMemorySyncConfigSummary(const std::filesystem::path& configPath);

/// Toggle `memory_sync.enabled = true|false` in `configPath`, preserving all unrelated
/// sections, keys, and comments, and creating `[memory_sync]` if absent.
[[nodiscard]] Result<MemorySyncToggleResult>
setMemorySyncEnabledInConfig(const std::filesystem::path& configPath, bool enabled);

/// Evaluate sync health for `yams doctor --sync` (and default `yams doctor`) from config
/// state, daemon reachability, and optional daemon memory-sync status.
[[nodiscard]] SyncDoctorReport evaluateSyncDoctorHealth(const SyncDoctorInput& input);

/// Render a `SyncDoctorReport` as human-readable text with copy-pasteable recovery hints.
[[nodiscard]] std::string formatSyncDoctorReportText(const SyncDoctorReport& report);

/// Render a `SyncDoctorReport` as structured JSON.
[[nodiscard]] nlohmann::json formatSyncDoctorReportJson(const SyncDoctorReport& report);

/// Build the 1-line summary and JSON `sync` object for `yams status`.
[[nodiscard]] SyncStatusSummary
buildSyncStatusSummary(const MemorySyncConfigSummary& config,
                       const std::optional<daemon::MemorySyncResponse>& syncStatus);

enum class PairWatchPhase : std::uint8_t {
    Waiting = 0,
    Connected = 1,
    Synced = 2,
    AuthError = 3,
    TimedOut = 4,
    Cancelled = 5,
};

struct PairWatchSnapshot {
    std::uint64_t peerCount{0};
    std::uint64_t inboundSessions{0};
    std::uint64_t inboundFailures{0};
    std::uint64_t outboundSessions{0};
    std::uint64_t successfulCycles{0};
    std::uint64_t records{0};
    std::uint64_t authFailures{0};
    std::string lastInboundFailureStage;
    std::string lastInboundFailure;
    std::vector<std::string> connectedPeerIds;
};

struct PairWatchState {
    PairWatchPhase phase{PairWatchPhase::Waiting};
    std::uint64_t baselinePeerCount{0};
    std::uint64_t baselineInboundSessions{0};
    std::uint64_t baselineInboundFailures{0};
    std::uint64_t baselineSuccessfulCycles{0};
    std::uint64_t baselineAuthFailures{0};
    std::vector<std::string> baselinePeerIds;
    std::string connectedPeerId;
    std::string statusLine;
    std::string hint;
    bool done{false};
};

/// Construct the initial `PairWatchState` from a baseline daemon Status + Peers snapshot.
[[nodiscard]] PairWatchState makeInitialPairWatchState(const PairWatchSnapshot& baseline);

/// Pure state-machine transition for `yams p2p pair --watch`.
/// Computes the next watch phase, formatted live status line, and any actionable recovery hint
/// without performing I/O or touching TTYs.
[[nodiscard]] PairWatchState stepPairWatch(const PairWatchState& previous,
                                           const PairWatchSnapshot& current,
                                           std::uint32_t elapsedSeconds,
                                           std::uint32_t timeoutSeconds, std::size_t spinnerIndex,
                                           bool cancelled = false);

} // namespace yams::cli
