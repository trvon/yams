// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#include <atomic>
#include <chrono>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>

// pi-lens-ignore: fatal error
#include <nlohmann/json.hpp>
#include <spdlog/spdlog.h>
#include <CLI/CLI.hpp>

#include <yams/cli/command.h>
#include <yams/cli/daemon_helpers.h>
#include <yams/cli/p2p_pair_ux.h>
#include <yams/cli/p2p_status_format.h>
#include <yams/cli/ui_helpers.hpp>
#include <yams/cli/yams_cli.h>
#include <yams/config/config_helpers.h>
#include <yams/core/types.h>
#include <yams/daemon/client/daemon_client.h>
#include <yams/daemon/client/process_discovery.h>
#include <yams/memory_sync/sync_trust.h>

namespace yams::cli {

namespace {

Result<std::string> readValueOrFile(std::string_view valueOrFile) {
    if (valueOrFile.empty() || valueOrFile.front() != '@') {
        return std::string(valueOrFile);
    }

    std::ifstream in{std::string(valueOrFile.substr(1)), std::ios::binary};
    if (!in) {
        return Error{ErrorCode::IOError, "cannot open file: " + std::string(valueOrFile.substr(1))};
    }
    std::ostringstream out;
    out << in.rdbuf();
    return out.str();
}

Result<std::string> formatPublish(std::string_view key, std::size_t size, bool json) {
    if (!json) {
        return "published " + std::string(key) + " (" + std::to_string(size) + " bytes)";
    }
    nlohmann::json output;
    output["key"] = key;
    output["published"] = true;
    output["size"] = size;
    return output.dump(2);
}

Result<std::string> formatDelete(std::string_view key, bool json) {
    if (!json) {
        return "deleted " + std::string(key);
    }
    nlohmann::json output;
    output["key"] = key;
    output["deleted"] = true;
    return output.dump(2);
}

Result<std::string> formatRead(std::string_view key, const std::string& value, bool json) {
    if (!json) {
        return value;
    }
    static constexpr char kHex[] = "0123456789abcdef";
    std::string hex;
    hex.reserve(value.size() * 2);
    for (const unsigned char byte : value) {
        hex.push_back(kHex[byte >> 4]);
        hex.push_back(kHex[byte & 0xf]);
    }
    nlohmann::json output;
    output["key"] = key;
    output["size"] = value.size();
    output["value_hex"] = hex;
    return output.dump(2);
}

Result<nlohmann::json> parseControlPayload(const daemon::MemorySyncResponse& response) {
    try {
        return nlohmann::json::parse(response.value);
    } catch (const std::exception& error) {
        return Error{ErrorCode::SerializationError,
                     std::string("daemon returned malformed P2P response: ") + error.what()};
    }
}

Result<std::string> formatIdentity(const daemon::MemorySyncResponse& response, bool json) {
    auto payload = parseControlPayload(response);
    if (!payload) {
        return payload.error();
    }
    if (json) {
        return payload.value().dump(2);
    }
    return "Node ID: " + payload.value().value("node_id", std::string{}) +
           "\nSPKI pin: " + payload.value().value("spki_pin", std::string{});
}

Result<std::string> formatEnroll(const daemon::MemorySyncResponse& response, bool json) {
    auto payload = parseControlPayload(response);
    if (!payload) {
        return payload.error();
    }
    if (json) {
        return payload.value().dump(2);
    }
    return "Enrolled " + payload.value().value("node_id", std::string{}) + " with SPKI pin " +
           payload.value().value("spki_pin", std::string{});
}

Result<std::string> formatConnect(const daemon::MemorySyncResponse& response, bool json) {
    auto payload = parseControlPayload(response);
    if (!payload) {
        return payload.error();
    }
    if (json) {
        return payload.value().dump(2);
    }
    const auto& value = payload.value();
    return "connected " + value.value("peer_node_id", std::string{}) +
           " (sent=" + std::to_string(value.value("deltas_sent", std::uint64_t{0})) +
           ", received=" + std::to_string(value.value("deltas_received", std::uint64_t{0})) + ")";
}

Result<std::string> formatDisconnect(const daemon::MemorySyncResponse& response, bool json) {
    auto payload = parseControlPayload(response);
    if (!payload) {
        return payload.error();
    }
    if (json) {
        return payload.value().dump(2);
    }
    return "disconnected " + payload.value().value("node_id", std::string{});
}

Result<std::string> formatForget(const daemon::MemorySyncResponse& response, bool json) {
    auto payload = parseControlPayload(response);
    if (!payload) {
        return payload.error();
    }
    if (json) {
        return payload.value().dump(2);
    }
    return "forgot " + payload.value().value("node_id", std::string{});
}

Result<std::string> formatPeers(const daemon::MemorySyncResponse& response, bool json) {
    auto payload = parseControlPayload(response);
    if (!payload) {
        return payload.error();
    }
    if (!payload.value().is_array()) {
        return Error{ErrorCode::SerializationError, "daemon P2P peer response is not an array"};
    }
    if (json) {
        return payload.value().dump(2);
    }
    if (payload.value().empty()) {
        return std::string{"no peers"};
    }
    std::ostringstream out;
    for (std::size_t index = 0; index < payload.value().size(); ++index) {
        const auto& peer = payload.value().at(index);
        if (index != 0) {
            out << '\n';
        }
        out << peer.value("node_id", "<unknown>") << "  " << peer.value("endpoint", "<inbound>")
            << "  remembered=" << (peer.value("remembered", false) ? "yes" : "no")
            << "  last_connected_ms=" << peer.value("last_connected_ms", std::int64_t{0});
    }
    return out.str();
}

} // namespace

Result<std::string> formatP2pStatus(const daemon::MemorySyncResponse& response, bool json) {
    if (!response.started) {
        return Error{ErrorCode::InvalidState, "memory sync service is not started"};
    }
    if (!json) {
        std::ostringstream out;
        // pi-lens-ignore: clang:no_member -- additive response field is compiled by Meson.
        out << "backend=" << response.backend << " node_id=" << response.nodeId
            << " corpus_id=" << response.corpusId << " corpus_epoch=" << response.corpusEpoch
            << " mode=" << response.mode << " trust=" << response.trustMode
            << " peers=" << response.peerCount << " records=" << response.records
            << " quarantined=" << response.quarantinedRecords
            << " auth_failures=" << response.authFailures
            << " successful_cycles=" << response.successfulCycles
            << " failed_cycles=" << response.failedCycles
            << " last_success_age_ms=" << response.lastSuccessAgeMs
            << " inbound_sessions=" << response.inboundSessions
            << " inbound_failures=" << response.inboundFailures
            << " apply_cycles=" << response.applyCycles
            << " apply_failed_cycles=" << response.applyFailedCycles
            << " deferred=" << response.deferredRecords()
            << " oldest_deferral_age_ms=" << response.oldestDeferralAgeMs
            << " publish_skipped_cycles=" << response.publishSkippedCycles
            << " publish_failed_cycles=" << response.publishFailedCycles
            << " quarantined_writers=" << response.quarantinedWriters
            << " outbound_sessions=" << response.outboundSessions
            << " outbound_failures=" << response.outboundFailures;
        out << "\napply deferred_content=" << response.deferredContent
            << " deferred_metadata=" << response.deferredMetadata
            << " deferred_vector=" << response.deferredVector
            << " deferred_topology=" << response.deferredTopology
            << " failures_content=" << response.applyFailuresContent
            << " failures_metadata=" << response.applyFailuresMetadata
            << " failures_vector=" << response.applyFailuresVector
            << " failures_topology=" << response.applyFailuresTopology;
        if (response.applyFailures() > 0) {
            out << "\nlast apply failure (" << response.lastApplyFailureAgeMs / 1000 << "s ago) at "
                << response.lastApplyFailureStage << ": " << response.lastApplyFailure;
        }
        if (response.inboundFailures > 0) {
            out << "\nlast inbound failure (" << response.lastInboundFailureAgeMs / 1000
                << "s ago) at " << response.lastInboundFailureStage << ": "
                << response.lastInboundFailure;
        }
        if (response.outboundFailures > 0) {
            out << "\nlast outbound failure (" << response.lastOutboundFailureAgeMs / 1000
                << "s ago) to " << response.lastOutboundFailure;
        }
        return out.str();
    }
    nlohmann::json output;
    output["backend"] = response.backend;
    output["node_id"] = response.nodeId;
    output["records"] = response.records;
    output["quarantined"] = response.quarantinedRecords;
    output["auth_failures"] = response.authFailures;
    output["successful_cycles"] = response.successfulCycles;
    output["failed_cycles"] = response.failedCycles;
    output["last_success_age_ms"] = response.lastSuccessAgeMs;
    output["corpus_id"] = response.corpusId;
    output["corpus_epoch"] = response.corpusEpoch;
    output["mode"] = response.mode;
    output["trust"] = response.trustMode;
    // pi-lens-ignore: clang:no_member -- additive response field is compiled by Meson.
    output["peer_count"] = response.peerCount;
    output["started"] = response.started;
    output["inbound_sessions"] = response.inboundSessions;
    output["inbound_failures"] = response.inboundFailures;
    if (response.inboundFailures > 0) {
        output["last_inbound_failure"] = {{"stage", response.lastInboundFailureStage},
                                          {"error", response.lastInboundFailure},
                                          {"age_ms", response.lastInboundFailureAgeMs}};
    }
    output["outbound_sessions"] = response.outboundSessions;
    output["outbound_failures"] = response.outboundFailures;
    if (response.outboundFailures > 0) {
        output["last_outbound_failure"] = {{"error", response.lastOutboundFailure},
                                           {"age_ms", response.lastOutboundFailureAgeMs}};
    }
    output["quarantined_writers"] = response.quarantinedWriters;
    nlohmann::json apply;
    apply["cycles"] = response.applyCycles;
    apply["failed_cycles"] = response.applyFailedCycles;
    apply["deferred"] = {{"total", response.deferredRecords()},
                         {"content", response.deferredContent},
                         {"metadata", response.deferredMetadata},
                         {"vector", response.deferredVector},
                         {"topology", response.deferredTopology}};
    apply["oldest_deferral_age_ms"] = response.oldestDeferralAgeMs;
    apply["failures"] = {{"total", response.applyFailures()},
                         {"content", response.applyFailuresContent},
                         {"metadata", response.applyFailuresMetadata},
                         {"vector", response.applyFailuresVector},
                         {"topology", response.applyFailuresTopology}};
    if (response.applyFailures() > 0) {
        apply["last_failure"] = {{"stage", response.lastApplyFailureStage},
                                 {"error", response.lastApplyFailure},
                                 {"age_ms", response.lastApplyFailureAgeMs}};
    }
    apply["publish_skipped_cycles"] = response.publishSkippedCycles;
    apply["publish_failed_cycles"] = response.publishFailedCycles;
    output["apply"] = std::move(apply);
    return output.dump(2);
}

class P2PCommand : public ICommand {
public:
    std::string getName() const override { return "p2p"; }

    std::string getDescription() const override {
        return "Secure direct daemon-to-daemon corpus sync";
    }

    void registerCommand(CLI::App& app, YamsCLI* cli) override {
        cli_ = cli;
        auto* cmd = app.add_subcommand("p2p", getDescription());
        cmd->require_subcommand(1);

        auto* identity = cmd->add_subcommand("identity", "Show the local node ID and SPKI pin");
        identity->add_flag("--json", jsonOutput_, "Emit JSON");
        identity->callback([this]() { failOn(runIdentity()); });

        auto* enroll =
            cmd->add_subcommand("enroll", "Approve a peer node ID and SPKI pin out of band");
        enroll->add_option("node-id", enrollNodeId_, "Peer node id")->required();
        enroll->add_option("spki-pin", enrollPin_, "Peer SHA-256 SPKI pin")->required();
        enroll->add_flag("--json", jsonOutput_, "Emit JSON");
        enroll->callback([this]() { failOn(runEnroll()); });

        auto* connect = cmd->add_subcommand("connect", "Connect and synchronize with a peer");
        connect
            ->add_option("connection", connectionString_,
                         "host:port or yams://host:port with optional query parameters")
            ->required();
        connect->add_flag("--json", jsonOutput_, "Emit JSON");
        connect->callback([this]() { failOn(runConnect()); });

        auto* disconnect =
            cmd->add_subcommand("disconnect", "Disable automatic reconnect for a peer");
        disconnect->add_option("node-id", disconnectNodeId_, "Peer node id")->required();
        disconnect->add_flag("--json", jsonOutput_, "Emit JSON");
        disconnect->callback([this]() { failOn(runDisconnect()); });

        auto* forget =
            cmd->add_subcommand("forget", "Remove a peer's pinned identity (key rotation)");
        forget->add_option("node-id", forgetNodeId_, "Peer node id")->required();
        forget->add_flag("--json", jsonOutput_, "Emit JSON");
        forget->callback([this]() { failOn(runForget()); });

        auto* peers = cmd->add_subcommand("peers", "List trusted peers and reconnect state");
        peers->add_flag("--json", jsonOutput_, "Emit JSON");
        peers->callback([this]() { failOn(runPeers()); });

        auto* publish = cmd->add_subcommand("publish", "Publish a value under a key");
        publish->add_option("key", publishKey_, "Logical key")->required();
        publish->add_option("value", publishValue_, "Value or @file to read bytes from")
            ->required();
        publish->add_flag("--json", jsonOutput_, "Emit JSON");
        publish->callback([this]() { failOn(runPublish()); });

        auto* remove = cmd->add_subcommand("delete", "Publish a causal tombstone for a key");
        remove->add_option("key", deleteKey_, "Logical key")->required();
        remove->add_flag("--json", jsonOutput_, "Emit JSON");
        remove->callback([this]() { failOn(runDelete()); });

        auto* read = cmd->add_subcommand("read", "Read the daemon's merged value for a key");
        read->add_option("key", readKey_, "Logical key")->required();
        read->add_flag("--json", jsonOutput_, "Emit JSON");
        read->callback([this]() { failOn(runRead()); });

        auto* status = cmd->add_subcommand("status", "Daemon memory-sync status");
        status->add_flag("--json", jsonOutput_, "Emit JSON");
        status->callback([this]() { failOn(runStatus()); });

        auto* pair = cmd->add_subcommand(
            "pair", "Show a pairing QR/URI for this node, or enroll and connect to a peer URI");
        pair->add_option("uri", pairUri_,
                         "Optional yams:// pairing URI from another device to enroll and connect");
        pair->add_flag("-y,--yes", pairAssumeYes_, "Skip interactive confirmation when pairing");
        pair->add_flag("--json", jsonOutput_, "Emit JSON");
        pair->add_flag("--no-qr", pairNoQr_, "Do not print the terminal QR code");
        pair->add_option("--host", pairHost_, "Advertised host/IP for the pairing URI");
        pair->add_option("--port", pairPort_, "Advertised TCP port for the pairing URI");
        pair->add_option("--ring", pairRing_, "Corpus/ring name override for the pairing URI");
        pair->add_option("--role", pairRole_, "Role granted to the joining peer (writer)")
            ->default_val("writer")
            ->check(CLI::IsMember({"writer", "reader"}));
        pairTtlOption_ = pair->add_option("--ttl", pairTtlSeconds_,
                                          "Pairing invite TTL in seconds (60..86400, default 1800)")
                             ->default_val(SignedInviteRequest::kDefaultTtlSeconds)
                             ->check(CLI::Range(SignedInviteRequest::kMinTtlSeconds,
                                                SignedInviteRequest::kMaxTtlSeconds));
        pair->add_option("--mailbox", pairMailbox_, "Optional mailbox relay URL");
        pairWatchOption_ =
            pair->add_flag("--watch,!--no-watch", pairWatch_,
                           "Watch for an incoming peer connection and sync completion "
                           "(default: on for interactive TTY, off with --json)");
        pairTimeoutOption_ = pair->add_option("--timeout", pairWatchTimeoutSeconds_,
                                              "Maximum seconds to watch for a peer connection "
                                              "(default: min(ttl, 300))")
                                 ->check(CLI::Range(1U, SignedInviteRequest::kMaxTtlSeconds));
        pair->callback([this]() { failOn(runPair()); });

        auto* pause = cmd->add_subcommand("pause", "Pause memory sync in config.toml");
        pause->add_option("--config", syncConfigPath_, "Path to config.toml");
        pause->add_flag("--json", jsonOutput_, "Emit JSON");
        pause->callback([this]() { failOn(runToggleSync(false)); });

        auto* resume = cmd->add_subcommand("resume", "Resume memory sync in config.toml");
        resume->add_option("--config", syncConfigPath_, "Path to config.toml");
        resume->add_flag("--json", jsonOutput_, "Emit JSON");
        resume->callback([this]() { failOn(runToggleSync(true)); });
    }

    Result<void> execute() override { return {}; }

private:
    void failOn(Result<void> result) {
        if (!result) {
            spdlog::error("p2p command failed: {}", result.error().message);
            throw CLI::RuntimeError(1);
        }
    }

    Result<daemon::MemorySyncResponse> call(daemon::MemorySyncRequest request) const {
        if (cli_ == nullptr) {
            return Error{ErrorCode::NotInitialized, "CLI context unavailable"};
        }
        daemon::ClientConfig config;
        const auto configuredSocket = YamsCLI::resolveConfiguredDaemonSocketPath();
        // Discover the live daemon socket (e.g. a packaged/systemd service running on a different
        // socket than the per-user default) before giving up, matching `yams daemon status`.
        const auto liveSocket = daemon::client::discoverLiveDaemonSocket(
            configuredSocket, YamsCLI::resolveConfiguredDaemonPidFilePath(), true);
        config.socketPath = liveSocket && !liveSocket->empty() ? *liveSocket : configuredSocket;
        config.autoStart = false;
        config.requestTimeout = std::chrono::seconds(30);
        if (!daemon::DaemonClient::isDaemonRunning(config.socketPath)) {
            return Error{ErrorCode::NotFound,
                         "daemon is not running on socket: " + config.socketPath.string()};
        }
        if (config.socketPath != configuredSocket) {
            spdlog::info("Using live daemon socket '{}' instead of configured '{}'",
                         config.socketPath.string(), configuredSocket.string());
        }
        auto leaseResult = acquire_cli_daemon_client_shared_with_policy(
            config, CliDaemonAccessPolicy::RequireSocket, 1, 1, config.requestTimeout);
        if (!leaseResult) {
            return leaseResult.error();
        }
        auto lease = std::move(leaseResult.value().lease);
        return run_result((*lease)->call<daemon::MemorySyncRequest>(request),
                          config.requestTimeout);
    }

    Result<void> runIdentity() {
        auto response = call({daemon::MemorySyncOperation::Identity, {}, {}});
        if (!response) {
            return response.error();
        }
        auto output = formatIdentity(response.value(), jsonOutput_);
        if (!output) {
            return output.error();
        }
        std::cout << output.value() << "\n";
        return {};
    }

    Result<void> runEnroll() {
        auto response = call({daemon::MemorySyncOperation::Enroll, enrollNodeId_, enrollPin_});
        if (!response) {
            return response.error();
        }
        auto output = formatEnroll(response.value(), jsonOutput_);
        if (!output) {
            return output.error();
        }
        std::cout << output.value() << "\n";
        return {};
    }

    Result<void> runConnect() {
        auto response = call({daemon::MemorySyncOperation::Connect, connectionString_, {}});
        if (!response) {
            return response.error();
        }
        auto output = formatConnect(response.value(), jsonOutput_);
        if (!output) {
            return output.error();
        }
        std::cout << output.value() << "\n";
        return {};
    }

    Result<void> runDisconnect() {
        auto response = call({daemon::MemorySyncOperation::Disconnect, disconnectNodeId_, {}});
        if (!response) {
            return response.error();
        }
        auto output = formatDisconnect(response.value(), jsonOutput_);
        if (!output) {
            return output.error();
        }
        std::cout << output.value() << "\n";
        return {};
    }

    Result<void> runForget() {
        auto response = call({daemon::MemorySyncOperation::Forget, forgetNodeId_, {}});
        if (!response) {
            return response.error();
        }
        auto output = formatForget(response.value(), jsonOutput_);
        if (!output) {
            return output.error();
        }
        std::cout << output.value() << "\n";
        return {};
    }

    Result<void> runPeers() {
        auto response = call({daemon::MemorySyncOperation::Peers, {}, {}});
        if (!response) {
            return response.error();
        }
        auto output = formatPeers(response.value(), jsonOutput_);
        if (!output) {
            return output.error();
        }
        std::cout << output.value() << "\n";
        return {};
    }

    Result<void> runPublish() {
        auto value = readValueOrFile(publishValue_);
        if (!value) {
            return value.error();
        }
        auto response = call({daemon::MemorySyncOperation::Publish, publishKey_, value.value()});
        if (!response) {
            return response.error();
        }
        auto output = formatPublish(publishKey_, value.value().size(), jsonOutput_);
        if (!output) {
            return output.error();
        }
        std::cout << output.value() << "\n";
        return {};
    }

    Result<void> runDelete() {
        auto response = call({daemon::MemorySyncOperation::Delete, deleteKey_, {}});
        if (!response) {
            return response.error();
        }
        auto output = formatDelete(deleteKey_, jsonOutput_);
        if (!output) {
            return output.error();
        }
        std::cout << output.value() << "\n";
        return {};
    }

    Result<void> runRead() {
        auto response = call({daemon::MemorySyncOperation::Read, readKey_, {}});
        if (!response) {
            return response.error();
        }
        auto output = formatRead(readKey_, response.value().value, jsonOutput_);
        if (!output) {
            return output.error();
        }
        std::cout << output.value() << "\n";
        return {};
    }

    Result<void> runStatus() {
        auto response = call({daemon::MemorySyncOperation::Status, {}, {}});
        if (!response) {
            return response.error();
        }
        auto output = formatP2pStatus(response.value(), jsonOutput_);
        if (!output) {
            return output.error();
        }
        std::cout << output.value() << "\n";
        return {};
    }

    static void splitListenAddress(std::string_view listen, std::string& hostOut,
                                   std::uint16_t& portOut) {
        if (listen.empty()) {
            return;
        }
        std::string_view hostPart;
        std::string_view portPart;
        if (listen.starts_with('[')) {
            const auto close = listen.find(']');
            if (close == std::string_view::npos || close + 2 >= listen.size() ||
                listen[close + 1] != ':') {
                return;
            }
            hostPart = listen.substr(1, close - 1);
            portPart = listen.substr(close + 2);
        } else {
            const auto colon = listen.rfind(':');
            if (colon == std::string_view::npos || colon + 1 >= listen.size()) {
                return;
            }
            hostPart = listen.substr(0, colon);
            portPart = listen.substr(colon + 1);
        }
        const bool isWildcardHost =
            hostPart.empty() || hostPart == "0.0.0.0" || hostPart == "::" || hostPart == "*";
        try {
            const unsigned long parsedPort = std::stoul(std::string(portPart));
            if (parsedPort > 0 && parsedPort <= 65535UL) {
                if (!isWildcardHost) {
                    hostOut = std::string(hostPart);
                }
                portOut = static_cast<std::uint16_t>(parsedPort);
            }
        } catch (...) {
        }
    }

    Result<void> runPair() {
        if (!pairUri_.empty()) {
            return runPairJoin();
        }
        return runPairOffer();
    }

    Result<void> runPairOffer() {
        const bool ttlExplicit = pairTtlOption_ != nullptr && pairTtlOption_->count() > 0;
        auto role = memory_sync::parseSyncRole(pairRole_);
        if (!role) {
            return Error{ErrorCode::InvalidArgument,
                         "invalid --role value (expected writer or reader)"};
        }
        if (role.value() == memory_sync::SyncRole::Reader) {
            return Error{ErrorCode::NotSupported,
                         "--role reader is not yet supported until daemon-enforced reader "
                         "enrollment is wired over IPC; use --role writer"};
        }

        auto idResp = call({daemon::MemorySyncOperation::Identity, {}, {}});
        if (!idResp) {
            if (idResp.error().code == ErrorCode::NotFound) {
                return Error{ErrorCode::NotFound,
                             idResp.error().message +
                                 ". Start the daemon first with: yams daemon start"};
            }
            return idResp.error();
        }
        auto idPayload = parseControlPayload(idResp.value());
        if (!idPayload) {
            return idPayload.error();
        }

        const auto cfgPath = yams::config::get_config_path();
        const auto cfg = readMemorySyncConfigSummary(cfgPath);

        PairingUri uri;
        uri.port = 9721;
        splitListenAddress(cfg.listen, uri.host, uri.port);
        if (!pairHost_.empty()) {
            uri.host = pairHost_;
        }
        if (uri.host.empty()) {
            return Error{ErrorCode::InvalidArgument,
                         "cannot determine advertised host: daemon listen address is a wildcard "
                         "or unset; pass --host <reachable-ip-or-hostname>"};
        }
        if (pairPort_ > 0) {
            uri.port = pairPort_;
        }
        const std::string activeCorpus =
            !idResp.value().corpusId.empty() ? idResp.value().corpusId : cfg.corpusId;
        if (!pairRing_.empty() && !activeCorpus.empty() && pairRing_ != activeCorpus) {
            return Error{ErrorCode::InvalidArgument,
                         "--ring '" + pairRing_ +
                             "' does not match the running daemon's active corpus '" +
                             activeCorpus + "'"};
        }
        uri.ring = !pairRing_.empty() ? pairRing_ : activeCorpus;
        uri.epoch = idResp.value().corpusEpoch > 0 ? idResp.value().corpusEpoch : cfg.corpusEpoch;
        if (uri.epoch == 0) {
            uri.epoch = 1;
        }
        uri.nodeId = idPayload.value().value("node_id", idResp.value().nodeId);
        uri.spkiPin = idPayload.value().value("spki_pin", std::string{});
        uri.role = role.value();
        uri.mailboxUrl = pairMailbox_;

        std::int64_t expiresAtUnixSec = 0;
        SignedInviteRequest inviteReq;
        inviteReq.corpusId = uri.ring;
        inviteReq.epoch = uri.epoch;
        inviteReq.role = uri.role;
        inviteReq.inviterNodeId = uri.nodeId;
        inviteReq.ttlSeconds = pairTtlSeconds_;
        if (!cfg.writerAuthManifestPath.empty()) {
            std::filesystem::path manifestPath(cfg.writerAuthManifestPath);
            if (!manifestPath.is_absolute() && cfgPath.has_parent_path()) {
                manifestPath = cfgPath.parent_path() / manifestPath;
            }
            inviteReq.writerAuthManifestPath = std::move(manifestPath);
        }
        if (!cfg.identityKeyPath.empty()) {
            std::filesystem::path keyPath(cfg.identityKeyPath);
            if (!keyPath.is_absolute()) {
                const auto dataDir =
                    cli_ != nullptr ? cli_->getDataPath() : std::filesystem::path{};
                if (!dataDir.empty()) {
                    keyPath = dataDir / keyPath;
                } else if (cfgPath.has_parent_path()) {
                    keyPath = cfgPath.parent_path() / keyPath;
                }
            }
            inviteReq.identityKeyPath = std::move(keyPath);
        } else if (inviteReq.writerAuthManifestPath.empty() && cli_ != nullptr) {
            const auto defaultKey = cli_->getDataPath() / "p2p" / "identity.pem";
            std::error_code ec;
            if (std::filesystem::exists(defaultKey, ec)) {
                inviteReq.identityKeyPath = defaultKey;
            }
        }

        if (!inviteReq.writerAuthManifestPath.empty() || !inviteReq.identityKeyPath.empty()) {
            auto minted = mintSignedInviteToken(inviteReq);
            if (minted) {
                uri.inviteToken = std::move(minted.value().tokenString);
                expiresAtUnixSec = minted.value().expiresAtUnixSec;
            } else if (ttlExplicit) {
                return minted.error();
            } else {
                spdlog::warn("Unable to mint signed invite token (pairing URI will omit tok=): {}",
                             minted.error().message);
            }
        } else if (ttlExplicit) {
            return Error{ErrorCode::NotFound,
                         "--ttl requires a readable local Ed25519 signing key "
                         "(memory_sync.writer_auth_manifest or memory_sync.identity_key)"};
        }

        auto built = buildPairingUri(uri);
        if (!built) {
            return built.error();
        }
        const std::string sas = derivePairingSas(uri);

        if (jsonOutput_) {
            nlohmann::json out = {
                {"mode", "invite"},
                {"uri", built.value()},
                {"sas", sas},
                {"host", uri.host},
                {"port", uri.port},
                {"ring", uri.ring},
                {"epoch", uri.epoch},
                {"node", uri.nodeId},
                {"pin", uri.spkiPin},
                {"role", std::string(memory_sync::syncRoleToString(uri.role))},
            };
            if (!uri.inviteToken.empty()) {
                out["token"] = uri.inviteToken;
                out["expires_at"] = expiresAtUnixSec;
            }
            if (!uri.mailboxUrl.empty()) {
                out["mailbox"] = uri.mailboxUrl;
            }
            std::cout << out.dump(2) << '\n';
            return {};
        }

        std::cout << "Pairing URI: " << built.value() << "\n";
        std::cout << "SAS Code:    " << sas << "\n";
        std::cout << "Ring:        " << uri.ring << " (epoch " << uri.epoch
                  << ", role=" << memory_sync::syncRoleToString(uri.role) << ")\n";
        if (!uri.mailboxUrl.empty()) {
            std::cout << "Mailbox:     " << uri.mailboxUrl << "\n";
        }
        if (!pairNoQr_) {
            auto qr = renderTerminalQrUtf8(built.value());
            if (qr) {
                std::cout << "\n" << qr.value() << "\n";
            } else {
                spdlog::warn("Unable to render pairing QR code: {}", qr.error().message);
            }
        }
        std::cout << "\nOn the other device, run:\n  yams p2p pair '" << built.value() << "'\n";

        const bool shouldWatch = (pairWatchOption_ != nullptr && pairWatchOption_->count() > 0)
                                     ? pairWatch_
                                     : (ui::stdout_is_tty() && !jsonOutput_);
        if (shouldWatch && !jsonOutput_) {
            const std::uint32_t watchTimeoutSec =
                (pairTimeoutOption_ != nullptr && pairTimeoutOption_->count() > 0)
                    ? pairWatchTimeoutSeconds_
                    : std::min<std::uint32_t>(pairTtlSeconds_, 300U);
            return runPairWatchLoop(watchTimeoutSec);
        }
        return {};
    }

    PairWatchSnapshot fetchPairWatchSnapshot() const {
        PairWatchSnapshot snap;
        if (auto statusResp = call({daemon::MemorySyncOperation::Status, {}, {}}); statusResp) {
            const auto& st = statusResp.value();
            snap.peerCount = st.peerCount;
            snap.inboundSessions = st.inboundSessions;
            snap.inboundFailures = st.inboundFailures;
            snap.outboundSessions = st.outboundSessions;
            snap.successfulCycles = st.successfulCycles;
            snap.records = st.records;
            snap.authFailures = st.authFailures;
            snap.lastInboundFailureStage = st.lastInboundFailureStage;
            snap.lastInboundFailure = st.lastInboundFailure;
        }
        if (auto peersResp = call({daemon::MemorySyncOperation::Peers, {}, {}}); peersResp) {
            if (auto payload = parseControlPayload(peersResp.value());
                payload && payload.value().is_array()) {
                for (const auto& peer : payload.value()) {
                    if (peer.is_object()) {
                        const auto id = peer.value("node_id", std::string{});
                        if (!id.empty()) {
                            snap.connectedPeerIds.push_back(id);
                        }
                    }
                }
            }
        }
        return snap;
    }

    static std::atomic<bool>& pairWatchInterrupted() noexcept {
        static std::atomic<bool> interrupted{false};
        return interrupted;
    }

    static void handlePairWatchSigInt(int) noexcept {
        pairWatchInterrupted().store(true, std::memory_order_release);
    }

    Result<void> runPairWatchLoop(std::uint32_t timeoutSeconds) {
        pairWatchInterrupted().store(false, std::memory_order_release);
        auto prevHandler = std::signal(SIGINT, &P2PCommand::handlePairWatchSigInt);
        struct SignalGuard {
            void (*prev)(int);
            ~SignalGuard() { std::signal(SIGINT, prev); }
        } signalGuard{prevHandler};

        std::cout << "\n";
        ui::LiveLine liveLine(std::cout);

        const auto baseline = fetchPairWatchSnapshot();
        PairWatchState state = makeInitialPairWatchState(baseline);
        const auto start = std::chrono::steady_clock::now();
        std::size_t spinnerIdx = 0;

        state = stepPairWatch(state, baseline, 0U, timeoutSeconds, spinnerIdx++,
                              pairWatchInterrupted().load(std::memory_order_acquire));
        liveLine.update(state.statusLine);

        while (!state.done) {
            // Sleep in 100ms slices for up to 1s so Ctrl-C interrupts promptly.
            for (int slice = 0; slice < 10; ++slice) {
                if (pairWatchInterrupted().load(std::memory_order_acquire)) {
                    break;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
            const bool interrupted = pairWatchInterrupted().load(std::memory_order_acquire);
            const auto elapsed =
                static_cast<std::uint32_t>(std::chrono::duration_cast<std::chrono::seconds>(
                                               std::chrono::steady_clock::now() - start)
                                               .count());
            const auto snapshot = interrupted ? baseline : fetchPairWatchSnapshot();
            state =
                stepPairWatch(state, snapshot, elapsed, timeoutSeconds, spinnerIdx++, interrupted);
            if (state.done) {
                liveLine.finish(state.statusLine);
            } else {
                liveLine.update(state.statusLine);
            }
        }

        if (!state.hint.empty()) {
            std::cout << state.hint << "\n";
        }
        if (state.phase == PairWatchPhase::AuthError) {
            return Error{ErrorCode::Unauthorized, state.statusLine};
        }
        return {};
    }

    Result<void> runPairJoin() {
        auto parsed = parsePairingUri(pairUri_);
        if (!parsed) {
            return parsed.error();
        }
        const auto& uri = parsed.value();
        if (!uri.inviteToken.empty()) {
            auto parsedToken = memory_sync::SyncInviteToken::fromTokenString(uri.inviteToken);
            if (!parsedToken) {
                return Error{ErrorCode::InvalidArgument,
                             "invalid signed invite token in pairing URI: " +
                                 parsedToken.error().message};
            }
            const auto& token = parsedToken.value();
            if (!token.verifySignature()) {
                return Error{ErrorCode::Unauthorized,
                             "signed invite token failed Ed25519 signature verification"};
            }
            const auto nowUnixSec = std::chrono::duration_cast<std::chrono::seconds>(
                                        std::chrono::system_clock::now().time_since_epoch())
                                        .count();
            if (token.isExpired(nowUnixSec)) {
                return Error{ErrorCode::Timeout, "signed invite token has expired"};
            }
            if (token.corpusId != uri.ring || token.epoch != uri.epoch ||
                token.inviterNodeId != uri.nodeId || token.role != uri.role) {
                return Error{ErrorCode::InvalidArgument,
                             "signed invite token claims do not match pairing URI"};
            }
        }
        if (uri.role == memory_sync::SyncRole::Reader) {
            return Error{ErrorCode::NotSupported,
                         "reader-scoped pairing URIs are not yet supported until daemon-enforced "
                         "reader enrollment is wired over IPC"};
        }
        if (jsonOutput_ && !pairAssumeYes_) {
            return Error{ErrorCode::InvalidArgument,
                         "--json requires --yes when joining a pairing URI (cannot prompt for "
                         "interactive SAS confirmation in JSON mode)"};
        }
        const std::string sas = derivePairingSas(uri);

        if (!jsonOutput_) {
            std::cout << "Peer Node:   " << uri.nodeId << "\n";
            std::cout << "Endpoint:    " << uri.host << ":" << uri.port << "\n";
            std::cout << "Ring:        " << uri.ring << " (epoch " << uri.epoch << ")\n";
            std::cout << "Role:        " << memory_sync::syncRoleToString(uri.role) << "\n";
            std::cout << "SPKI Pin:    " << uri.spkiPin << "\n";
            if (!uri.mailboxUrl.empty()) {
                std::cout << "Mailbox:     " << uri.mailboxUrl << "\n";
            }
            std::cout << "SAS Code:    " << sas << "\n";
        }

        if (!pairAssumeYes_) {
            std::cout << "Verify the SAS code matches the other device. Enroll and connect? [y/N]: "
                      << std::flush;
            std::string answer;
            if (!std::getline(std::cin, answer)) {
                return Error{ErrorCode::InvalidState,
                             "pairing cancelled (no confirmation; pass --yes to skip prompt)"};
            }
            yams::config::trim(answer);
            std::transform(answer.begin(), answer.end(), answer.begin(),
                           [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
            if (answer != "y" && answer != "yes") {
                return Error{ErrorCode::InvalidState, "pairing cancelled by user"};
            }
        }

        std::string localNodeId;
        std::string localSpkiPin;
        if (auto localIdResp = call({daemon::MemorySyncOperation::Identity, {}, {}}); localIdResp) {
            if (auto localIdPayload = parseControlPayload(localIdResp.value()); localIdPayload) {
                localNodeId = localIdPayload.value().value("node_id", localIdResp.value().nodeId);
                localSpkiPin = localIdPayload.value().value("spki_pin", std::string{});
            }
        }
        const std::string reciprocalEnrollCmd =
            (!localNodeId.empty() && !localSpkiPin.empty())
                ? ("yams p2p enroll " + localNodeId + " " + localSpkiPin)
                : std::string{};

        auto enrollResp = call({daemon::MemorySyncOperation::Enroll, uri.nodeId, uri.spkiPin});
        if (!enrollResp) {
            if (enrollResp.error().code == ErrorCode::NotFound) {
                return Error{ErrorCode::NotFound,
                             enrollResp.error().message +
                                 ". Start the daemon first with: yams daemon start"};
            }
            return enrollResp.error();
        }

        auto connectUri = toDaemonConnectUri(uri);
        if (!connectUri) {
            return connectUri.error();
        }
        auto connectResp = call({daemon::MemorySyncOperation::Connect, connectUri.value(), {}});
        if (!connectResp) {
            if (!reciprocalEnrollCmd.empty()) {
                return Error{connectResp.error().code,
                             connectResp.error().message +
                                 ". If the inviter enforces allow_first_contact = false, run on "
                                 "the inviter first: " +
                                 reciprocalEnrollCmd};
            }
            return connectResp.error();
        }

        if (jsonOutput_) {
            auto connectPayload = parseControlPayload(connectResp.value());
            nlohmann::json out = {
                {"mode", "join"},
                {"enrolled", true},
                {"connected", true},
                {"node", uri.nodeId},
                {"ring", uri.ring},
                {"epoch", uri.epoch},
                {"role", std::string(memory_sync::syncRoleToString(uri.role))},
                {"sas", sas},
                {"connect", connectPayload ? connectPayload.value() : nlohmann::json::object()},
            };
            if (!reciprocalEnrollCmd.empty()) {
                out["local_node"] = localNodeId;
                out["local_pin"] = localSpkiPin;
                out["reciprocal_enroll_command"] = reciprocalEnrollCmd;
            }
            std::cout << out.dump(2) << '\n';
            return {};
        }

        auto connectText = formatConnect(connectResp.value(), false);
        std::cout << "Paired and " << (connectText ? connectText.value() : "connected") << "\n";
        if (!reciprocalEnrollCmd.empty()) {
            std::cout << "\nTo complete mutual trust on the inviter (required with default "
                         "allow_first_contact = false), run:\n  "
                      << reciprocalEnrollCmd << "\n";
        }
        return {};
    }

    Result<void> runToggleSync(bool enabled) {
        const auto configPath = yams::config::get_config_path(syncConfigPath_);
        auto toggled = setMemorySyncEnabledInConfig(configPath, enabled);
        if (!toggled) {
            return toggled.error();
        }
        const auto& res = toggled.value();
        const std::string action = enabled ? "resumed" : "paused";
        const std::string nextStep = "yams daemon restart";

        if (jsonOutput_) {
            nlohmann::json out = {
                {"action", action},
                {"config_path", configPath.string()},
                {"previous_enabled", res.previousEnabled},
                {"enabled", res.newEnabled},
                {"section_created", res.sectionCreated},
                {"next_step", nextStep},
            };
            std::cout << out.dump(2) << '\n';
            return {};
        }

        std::cout << "Memory sync " << action << " in " << configPath.string()
                  << " (memory_sync.enabled = " << (enabled ? "true" : "false") << ").\n";
        std::cout << "Next step: reload the daemon to apply changes:\n  " << nextStep << "\n";
        return {};
    }

    YamsCLI* cli_{nullptr};
    std::string connectionString_;
    std::string disconnectNodeId_;
    std::string forgetNodeId_;
    std::string enrollNodeId_;
    std::string enrollPin_;
    std::string publishKey_;
    std::string publishValue_;
    std::string deleteKey_;
    std::string readKey_;
    std::string pairUri_;
    std::string pairHost_;
    std::uint16_t pairPort_{0};
    std::string pairRing_;
    std::string pairRole_{"writer"};
    std::uint32_t pairTtlSeconds_{SignedInviteRequest::kDefaultTtlSeconds};
    CLI::Option* pairTtlOption_{nullptr};
    std::string pairMailbox_;
    std::string syncConfigPath_;
    bool pairAssumeYes_{false};
    bool pairNoQr_{false};
    bool pairWatch_{false};
    std::uint32_t pairWatchTimeoutSeconds_{300};
    CLI::Option* pairWatchOption_{nullptr};
    CLI::Option* pairTimeoutOption_{nullptr};
    bool jsonOutput_{false};
};

std::unique_ptr<ICommand> createP2PCommand() {
    return std::make_unique<P2PCommand>();
}

} // namespace yams::cli
