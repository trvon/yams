// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright 2026 YAMS Contributors

#define YAMS_DAEMON_TEST_HOOKS_IMPL 1
// pi-lens-ignore: fatal error
#include <yams/daemon/p2p/p2p_manager.h>
#include <yams/profiling.h>
#undef YAMS_DAEMON_TEST_HOOKS_IMPL

// pi-lens-ignore: fatal error
#include <yams/daemon/p2p/p2p_delta.h>
#include <yams/daemon/p2p/p2p_transport.h>
// pi-lens-ignore: fatal error
#include <yams/memory_sync/memory_sync_config.h>
// pi-lens-ignore: fatal error
#include <yams/core/thread_name.h>
#include <yams/memory_sync/memory_sync_service.h>

#include "p2p_fuzz.h"
#include "p2p_json.h"

#include <spdlog/spdlog.h>

#include <algorithm>
#include <atomic>
#include <charconv>
#include <condition_variable>
#include <exception>
#include <functional>
#include <mutex>
#include <set>
#include <thread>
#include <unordered_map>
#include <utility>

namespace yams::daemon::p2p {
namespace {

template <typename T> Result<T> parseUnsigned(std::string_view value, std::string_view label) {
    T parsed{};
    const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), parsed);
    if (value.empty() || error != std::errc{} || end != value.data() + value.size()) {
        return Error{ErrorCode::InvalidArgument, "invalid P2P connection " + std::string(label)};
    }
    return parsed;
}

Result<bool> parseRemember(std::string_view value) {
    if (value == "true" || value == "1") {
        return true;
    }
    if (value == "false" || value == "0") {
        return false;
    }
    return Error{ErrorCode::InvalidArgument, "invalid P2P connection remember value"};
}

std::int64_t unixTimeMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

#if YAMS_DAEMON_TEST_HOOKS_ENABLED
std::mutex gReconnectLoopHookMutex;
std::function<void()> gReconnectLoopHook;

void invokeReconnectLoopHook() {
    std::function<void()> hook;
    {
        std::lock_guard<std::mutex> lock(gReconnectLoopHookMutex);
        hook = gReconnectLoopHook;
    }
    if (hook) {
        hook();
    }
}
#endif

PeerHandshakeConfig makeHandshakeConfig(memory_sync::MemorySyncService& service,
                                        const std::string& nodeId, const std::string& corpusId,
                                        std::uint64_t corpusEpoch, bool allowFirstContact,
                                        std::chrono::milliseconds timeout) {
    const auto state = service.replicationState();
    return PeerHandshakeConfig{
        .nodeId = nodeId,
        .corpusId = corpusId,
        .corpusEpoch = corpusEpoch,
        .localVersion = state.version,
        .localCommitments = state.commitments,
        .localQuarantinedWriters = state.quarantinedWriters,
        .resolveLocalCommitment =
            [&service](std::uint64_t counter) { return service.localHistoryCommitmentAt(counter); },
        .resolveLocalWindow =
            [&service](std::uint64_t peerCounter, std::size_t maxRecords,
                       std::size_t maxWireBytes) {
                return service.localHistoryWindowAfter(peerCounter, maxRecords, maxWireBytes);
            },
        .allowFirstContact = allowFirstContact,
        .timeout = timeout};
}

Result<void> enforcePeerHistory(memory_sync::MemorySyncService& service, const std::string& nodeId,
                                const PeerHandshakeResult& peer) {
    const auto localState = service.replicationState();
    if (localState.quarantinedWriters.contains(peer.peerNodeId)) {
        return Error{ErrorCode::InvalidData, "peer writer is durably quarantined"};
    }
    auto mismatch = requiresPeerWriterQuarantine(localState, peer, [&](std::uint64_t counter) {
        return service.historyCommitmentAt(peer.peerNodeId, counter);
    });
    if (!mismatch) {
        return mismatch.error();
    }
    if (!mismatch.value()) {
        return {};
    }
    // quarantineWriter logs the quarantine with the local counters; add the handshake's.
    const auto reason = std::string("history commitment mismatch at p2p handshake (frontier=") +
                        std::to_string(peer.peerVersion.get(peer.peerNodeId)) +
                        " prefix_matches=" + (peer.peerPrefixMatches ? "true" : "false") + ")";
    auto quarantined = service.quarantineWriter(peer.peerNodeId, nodeId, reason);
    if (!quarantined) {
        return quarantined.error();
    }
    return Error{ErrorCode::InvalidData, "authenticated peer writer history commitment mismatch"};
}

Result<void> writeQueryJson(detail::FrameSource& frames, const nlohmann::json& json,
                            std::chrono::milliseconds timeout) {
    try {
        const std::string text =
            json.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
        return frames.writeFrame(std::span<const std::byte>(
                                     reinterpret_cast<const std::byte*>(text.data()), text.size()),
                                 timeout, kP2pMaxControlFrameBytes);
    } catch (const std::exception& error) {
        return Error{ErrorCode::SerializationError, error.what()};
    }
}

detail::InboundSessionOutcome runInboundQuerySession(detail::FrameSource& frames,
                                                     const detail::ChannelIdentity& identity,
                                                     memory_sync::MemorySyncService& service,
                                                     PeerRegistry& registry,
                                                     const detail::InboundSessionOptions& options,
                                                     const nlohmann::json& helloJson) {
    using Stage = detail::InboundSessionStage;
    const auto sessionDeadline = std::chrono::steady_clock::now() + options.sessionTimeout;
    auto sessionCancelSignal = std::make_shared<std::atomic<bool>>(false);
    P2pQueryContext queryContext;
    queryContext.deadline = sessionDeadline;
    queryContext.cancellationSignal =
        options.cancellationSignal ? options.cancellationSignal : sessionCancelSignal;
    queryContext.isCancelled = [cb = options.isCancelled, external = options.cancellationSignal,
                                local = sessionCancelSignal]() -> bool {
        if (local && local->load(std::memory_order_acquire)) {
            return true;
        }
        if (external && external->load(std::memory_order_acquire)) {
            return true;
        }
        return cb && cb();
    };

    PeerHandshakeConfig queryConfig;
    queryConfig.nodeId = options.nodeId;
    queryConfig.corpusId = options.corpusId;
    queryConfig.corpusEpoch = options.corpusEpoch;
    queryConfig.allowFirstContact = false;
    queryConfig.mode = "query";
    queryConfig.timeout = options.timeout;

    const bool peerQuarantined =
        service.replicationState().quarantinedWriters.contains(identity.peerCertCn);
    const bool handlersConfigured =
        static_cast<bool>(options.onRemoteSearch) || static_cast<bool>(options.onRemoteFetch);

    auto accepted = detail::acceptQueryHandshakeWithHello(
        frames, identity, queryConfig, registry, helloJson, handlersConfigured, peerQuarantined);
    if (!accepted) {
        return {.stage = Stage::Handshake, .result = accepted.error()};
    }

    std::size_t sessionPayloadBytes = 0;

    for (std::size_t op = 0; op < kMaxP2pQueryOpsPerSession; ++op) {
        const auto now = std::chrono::steady_clock::now();
        const bool hostCancelled = (options.cancellationSignal &&
                                    options.cancellationSignal->load(std::memory_order_acquire)) ||
                                   (options.isCancelled && options.isCancelled());
        if (hostCancelled || now >= sessionDeadline) {
            sessionCancelSignal->store(true, std::memory_order_release);
            frames.close();
            return {.stage = Stage::Query,
                    .result =
                        Error{hostCancelled ? ErrorCode::OperationCancelled : ErrorCode::Timeout,
                              hostCancelled ? "p2p query session cancelled"
                                            : "p2p query session timed out"}};
        }
        const auto remainingMs =
            std::chrono::duration_cast<std::chrono::milliseconds>(sessionDeadline - now);
        const auto opTimeout =
            std::max(std::chrono::milliseconds(1), std::min(options.timeout, remainingMs));

        auto reqFrame = detail::readJson(frames, opTimeout);
        if (!reqFrame) {
            frames.close();
            if (reqFrame.error().code == ErrorCode::NotFound) {
                return {.stage = Stage::Query, .result = {}};
            }
            return {.stage = Stage::Query, .result = reqFrame.error()};
        }

        const auto& req = reqFrame.value();
        if (!req.is_object()) {
            frames.close();
            return {.stage = Stage::Query,
                    .result = Error{ErrorCode::ValidationError, "p2p query frame must be object"}};
        }
        std::string type;
        if (const auto typeIt = req.find("type"); typeIt != req.end()) {
            if (!typeIt->is_string()) {
                frames.close();
                return {.stage = Stage::Query,
                        .result =
                            Error{ErrorCode::ValidationError, "p2p query type must be a string"}};
            }
            type = typeIt->get<std::string>();
        }
        if (type == "bye") {
            frames.close();
            return {.stage = Stage::Query, .result = {}};
        }

        if (type == "remote_search" || type == "remote_fetch") {
            if (!admitP2pWork(options.canAdmitInbound)) {
                const char* replyType =
                    type == "remote_search" ? "remote_search_result" : "remote_fetch_meta";
                (void)writeQueryJson(
                    frames, nlohmann::json{{"type", replyType}, {"ok", false}, {"error", "busy"}},
                    opTimeout);
                continue;
            }
        }

        if (type == "remote_search") {
            if (!options.onRemoteSearch) {
                (void)writeQueryJson(
                    frames,
                    nlohmann::json{{"type", "remote_search_result"},
                                   {"ok", false},
                                   {"error", "remote_search handler is not configured"}},
                    opTimeout);
                continue;
            }
            const auto queryIt = req.find("query");
            if (queryIt == req.end() || !queryIt->is_string() ||
                queryIt->get_ref<const std::string&>().empty() ||
                queryIt->get_ref<const std::string&>().size() > kMaxP2pRemoteSearchQueryBytes) {
                (void)writeQueryJson(
                    frames,
                    nlohmann::json{{"type", "remote_search_result"},
                                   {"ok", false},
                                   {"error", "query must be a non-empty string <= 1024 bytes"}},
                    opTimeout);
                continue;
            }
            std::size_t limit = 20;
            if (const auto limitIt = req.find("limit"); limitIt != req.end()) {
                if (!limitIt->is_number_unsigned()) {
                    (void)writeQueryJson(
                        frames,
                        nlohmann::json{{"type", "remote_search_result"},
                                       {"ok", false},
                                       {"error", "limit must be an unsigned integer"}},
                        opTimeout);
                    continue;
                }
                const auto rawLimit = limitIt->get<std::uint64_t>();
                limit = static_cast<std::size_t>(
                    std::clamp<std::uint64_t>(rawLimit, 1U, kMaxP2pRemoteSearchLimit));
            }
            nlohmann::json tagsArr = nlohmann::json::array();
            if (const auto tagsIt = req.find("tags"); tagsIt != req.end()) {
                if (!tagsIt->is_array() || tagsIt->size() > kMaxP2pRemoteSearchTags) {
                    (void)writeQueryJson(
                        frames,
                        nlohmann::json{{"type", "remote_search_result"},
                                       {"ok", false},
                                       {"error", "tags must be an array of at most 32 strings"}},
                        opTimeout);
                    continue;
                }
                bool tagsValid = true;
                for (const auto& entry : *tagsIt) {
                    if (!entry.is_string() || entry.get_ref<const std::string&>().empty() ||
                        entry.get_ref<const std::string&>().size() > kMaxP2pIdentityBytes) {
                        tagsValid = false;
                        break;
                    }
                    tagsArr.push_back(entry);
                }
                if (!tagsValid) {
                    (void)writeQueryJson(
                        frames,
                        nlohmann::json{{"type", "remote_search_result"},
                                       {"ok", false},
                                       {"error", "invalid tag entry in remote_search"}},
                        opTimeout);
                    continue;
                }
            }
            std::string searchType = "hybrid";
            if (const auto stIt = req.find("search_type"); stIt != req.end()) {
                if (!stIt->is_string()) {
                    (void)writeQueryJson(frames,
                                         nlohmann::json{{"type", "remote_search_result"},
                                                        {"ok", false},
                                                        {"error", "search_type must be a string"}},
                                         opTimeout);
                    continue;
                }
                const auto& rawType = stIt->get_ref<const std::string&>();
                if (!rawType.empty() && rawType != "hybrid" && rawType != "semantic" &&
                    rawType != "fts") {
                    (void)writeQueryJson(frames,
                                         nlohmann::json{{"type", "remote_search_result"},
                                                        {"ok", false},
                                                        {"error", "unsupported search_type"}},
                                         opTimeout);
                    continue;
                }
                if (!rawType.empty()) {
                    searchType = rawType;
                }
            }
            nlohmann::json sanitized{
                {"query", queryIt->get_ref<const std::string&>()},
                {"limit", limit},
                {"tags", std::move(tagsArr)},
                {"search_type", std::move(searchType)},
            };
            auto result = options.onRemoteSearch(sanitized, queryContext);
            nlohmann::json response;
            if (!result) {
                response = {{"type", "remote_search_result"},
                            {"ok", false},
                            {"error", result.error().message}};
            } else {
                response = std::move(result.value());
                if (!response.is_object()) {
                    response = nlohmann::json::object();
                }
                response["type"] = "remote_search_result";
                response["ok"] = true;
                if (response.contains("results") && response["results"].is_array()) {
                    auto& resultsArr = response["results"];
                    auto serializedLen =
                        response.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace)
                            .size();
                    bool truncated = false;
                    if (const auto truncatedIt = response.find("truncated");
                        truncatedIt != response.end() && truncatedIt->is_boolean()) {
                        truncated = truncatedIt->get<bool>();
                    }
                    while (serializedLen > kMaxP2pQueryResultBytes && !resultsArr.empty()) {
                        resultsArr.erase(resultsArr.end() - 1);
                        truncated = true;
                        response["truncated"] = true;
                        response["total"] = resultsArr.size();
                        serializedLen =
                            response.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace)
                                .size();
                    }
                    if (truncated) {
                        response["truncated"] = true;
                        response["total"] = resultsArr.size();
                    }
                }
            }
            if (auto written = writeQueryJson(frames, response, opTimeout); !written) {
                frames.close();
                return {.stage = Stage::Query, .result = written.error()};
            }
            continue;
        }

        if (type == "remote_fetch") {
            if (!options.onRemoteFetch) {
                (void)writeQueryJson(
                    frames,
                    nlohmann::json{{"type", "remote_fetch_meta"},
                                   {"ok", false},
                                   {"error", "remote_fetch handler is not configured"}},
                    opTimeout);
                continue;
            }
            const auto hashIt = req.find("hash");
            if (hashIt == req.end() || !hashIt->is_string() ||
                !memory_sync::isSha256Digest(hashIt->get_ref<const std::string&>())) {
                (void)writeQueryJson(
                    frames,
                    nlohmann::json{{"type", "remote_fetch_meta"},
                                   {"ok", false},
                                   {"error", "hash must be a 64-character hex SHA-256 digest"}},
                    opTimeout);
                continue;
            }
            std::size_t maxBytes = kP2pMaxValuePayloadBytes;
            if (const auto maxIt = req.find("max_bytes"); maxIt != req.end()) {
                if (!maxIt->is_number_unsigned()) {
                    (void)writeQueryJson(
                        frames,
                        nlohmann::json{{"type", "remote_fetch_meta"},
                                       {"ok", false},
                                       {"error", "max_bytes must be an unsigned integer"}},
                        opTimeout);
                    continue;
                }
                const auto rawMax = maxIt->get<std::uint64_t>();
                if (rawMax == 0) {
                    (void)writeQueryJson(frames,
                                         nlohmann::json{{"type", "remote_fetch_meta"},
                                                        {"ok", false},
                                                        {"error", "max_bytes must be positive"}},
                                         opTimeout);
                    continue;
                }
                maxBytes = static_cast<std::size_t>(
                    std::min<std::uint64_t>(rawMax, kP2pMaxValuePayloadBytes));
            }
            if (sessionPayloadBytes >= kMaxP2pQuerySessionBytes) {
                if (auto written = writeQueryJson(frames,
                                                  nlohmann::json{{"type", "remote_fetch_meta"},
                                                                 {"ok", false},
                                                                 {"error", "session_byte_limit"}},
                                                  opTimeout);
                    !written) {
                    frames.close();
                    return {.stage = Stage::Query, .result = written.error()};
                }
                continue;
            }
            maxBytes = std::min(maxBytes, kMaxP2pQuerySessionBytes - sessionPayloadBytes);
            nlohmann::json sanitized{
                {"hash", hashIt->get_ref<const std::string&>()},
                {"max_bytes", maxBytes},
            };
            auto fetched = options.onRemoteFetch(sanitized, queryContext);
            if (!fetched) {
                if (auto written =
                        writeQueryJson(frames,
                                       nlohmann::json{{"type", "remote_fetch_meta"},
                                                      {"ok", false},
                                                      {"error", fetched.error().message}},
                                       opTimeout);
                    !written) {
                    frames.close();
                    return {.stage = Stage::Query, .result = written.error()};
                }
                continue;
            }
            auto& [meta, payload] = fetched.value();
            if (payload.size() > maxBytes || payload.size() > kP2pMaxValuePayloadBytes) {
                if (auto written = writeQueryJson(
                        frames,
                        nlohmann::json{{"type", "remote_fetch_meta"},
                                       {"ok", false},
                                       {"error", "fetched payload exceeds max_bytes"}},
                        opTimeout);
                    !written) {
                    frames.close();
                    return {.stage = Stage::Query, .result = written.error()};
                }
                continue;
            }
            if (sessionPayloadBytes >= kMaxP2pQuerySessionBytes ||
                payload.size() > kMaxP2pQuerySessionBytes - sessionPayloadBytes) {
                if (auto written = writeQueryJson(frames,
                                                  nlohmann::json{{"type", "remote_fetch_meta"},
                                                                 {"ok", false},
                                                                 {"error", "session_byte_limit"}},
                                                  opTimeout);
                    !written) {
                    frames.close();
                    return {.stage = Stage::Query, .result = written.error()};
                }
                continue;
            }
            sessionPayloadBytes += payload.size();
            if (!meta.is_object()) {
                meta = nlohmann::json::object();
            }
            meta["type"] = "remote_fetch_meta";
            meta["ok"] = true;
            meta["size"] = payload.size();
            if (auto written = writeQueryJson(frames, meta, opTimeout); !written) {
                frames.close();
                return {.stage = Stage::Query, .result = written.error()};
            }
            if (auto written = frames.writeFrame(payload, opTimeout, kP2pMaxValuePayloadBytes);
                !written) {
                frames.close();
                return {.stage = Stage::Query, .result = written.error()};
            }
            continue;
        }

        frames.close();
        return {.stage = Stage::Query,
                .result = Error{ErrorCode::ValidationError, "unsupported p2p query operation"}};
    }

    frames.close();
    return {.stage = Stage::Query, .result = {}};
}

} // namespace

detail::InboundSessionOutcome detail::runInboundSession(FrameSource& frames,
                                                        const ChannelIdentity& identity,
                                                        memory_sync::MemorySyncService& service,
                                                        PeerRegistry& registry,
                                                        const InboundSessionOptions& options) {
    using Stage = InboundSessionStage;
    auto helloFrame = detail::readJson(frames, options.timeout);
    if (!helloFrame) {
        frames.close();
        return {.stage = Stage::Handshake, .result = helloFrame.error()};
    }
    if (helloFrame.value().is_object()) {
        if (const auto modeIt = helloFrame.value().find("mode");
            modeIt != helloFrame.value().end() && modeIt->is_string() &&
            modeIt->get_ref<const std::string&>() == "query") {
            return runInboundQuerySession(frames, identity, service, registry, options,
                                          helloFrame.value());
        }
    }
    auto handshake = detail::acceptPeerHandshakeWithHello(
        frames, identity,
        makeHandshakeConfig(service, options.nodeId, options.corpusId, options.corpusEpoch,
                            options.allowFirstContact, options.timeout),
        registry, helloFrame.value());
    if (!handshake) {
        return {.stage = Stage::Handshake, .result = handshake.error()};
    }
    // The peer has passed mutual TLS + SPKI pinning / allow_first_contact trust admission.
    // Enroll its TLS-verified Ed25519 public key into runtime trust so direct deltas signed
    // with its key verify without requiring manual pre-listing in static writers.json.
    if (!identity.peerPublicKeyPem.empty()) {
        if (auto enrolled =
                service.enrollRuntimePeer(handshake.value().peerNodeId, identity.peerPublicKeyPem,
                                          memory_sync::SyncRole::Writer);
            !enrolled) {
            spdlog::warn("[p2p] failed to enroll runtime writer key for {}: {}",
                         handshake.value().peerNodeId, enrolled.error().message);
        }
    }
    if (auto history = enforcePeerHistory(service, options.nodeId, handshake.value()); !history) {
        detail::sendDeltaError(frames, "peer_history", history.error(),
                               std::min(options.timeout, std::chrono::milliseconds(1000)));
        frames.close();
        return {.stage = Stage::PeerHistory, .result = history.error()};
    }
    auto exchanged = detail::acceptDeltaExchange(
        frames, identity.localNodeId, service, handshake.value(),
        DeltaExchangeOptions{
            .maxDeltasPerBatch = 128, .maxBatches = 4096, .timeout = options.timeout});
    if (!exchanged) {
        return {.stage = Stage::DeltaExchange, .result = exchanged.error()};
    }
    if (auto history = enforcePeerHistory(service, options.nodeId, handshake.value()); !history) {
        return {.stage = Stage::PostExchangeHistory, .result = history.error()};
    }
    return {.stage = Stage::RegistryUpdate,
            .result = registry.updateInboundPeerState(handshake.value().peerNodeId,
                                                      options.corpusId, options.corpusEpoch,
                                                      service.currentVersion(), unixTimeMs())};
}

std::string P2pConnectionSpec::endpoint() const {
    const bool bracket = host.find(':') != std::string::npos;
    return (bracket ? "[" + host + "]" : host) + ":" + std::to_string(port);
}

namespace {

bool isAsciiAlnum(char c) {
    return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
}

// Hostnames and IPv4 literals: ASCII letters, digits, '.', '-', '_'.
bool isValidPlainHost(std::string_view host) {
    return !host.empty() && std::ranges::all_of(host, [](char c) {
        return isAsciiAlnum(c) || c == '.' || c == '-' || c == '_';
    });
}

// Bracketed IPv6 literals: hex digits, ':', '.', and an optional %zone of ASCII letters/digits.
bool isValidBracketedHost(std::string_view host) {
    if (host.empty() || host.find(':') == std::string_view::npos) {
        return false;
    }
    const auto zoneAt = host.find('%');
    const auto address = host.substr(0, zoneAt);
    const bool addressOk = std::ranges::all_of(address, [](char c) {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') ||
               c == ':' || c == '.';
    });
    if (!addressOk) {
        return false;
    }
    if (zoneAt == std::string_view::npos) {
        return true;
    }
    const auto zone = host.substr(zoneAt + 1);
    return !zone.empty() && std::ranges::all_of(zone, [](char c) {
        return isAsciiAlnum(c) || c == '.' || c == '-' || c == '_';
    });
}

} // namespace

Result<P2pConnectionSpec> parseP2pConnectionString(std::string_view connectionString) {
    constexpr std::string_view scheme = "yams://";
    if (connectionString.starts_with(scheme)) {
        connectionString.remove_prefix(scheme.size());
    }
    if (connectionString.empty() || connectionString.find('#') != std::string_view::npos ||
        connectionString.find('@') != std::string_view::npos ||
        connectionString.find('/') != std::string_view::npos) {
        return Error{ErrorCode::InvalidArgument, "invalid P2P connection string"};
    }

    const auto queryAt = connectionString.find('?');
    const auto authority = connectionString.substr(0, queryAt);
    const auto query = queryAt == std::string_view::npos ? std::string_view{}
                                                         : connectionString.substr(queryAt + 1);

    P2pConnectionSpec spec;
    std::string_view portText;
    if (authority.starts_with('[')) {
        const auto close = authority.find(']');
        if (close == std::string_view::npos || close == 1 || close + 1 >= authority.size() ||
            authority[close + 1] != ':') {
            return Error{ErrorCode::InvalidArgument, "invalid bracketed P2P address"};
        }
        spec.host = authority.substr(1, close - 1);
        if (!isValidBracketedHost(spec.host)) {
            return Error{ErrorCode::InvalidArgument, "invalid bracketed P2P address"};
        }
        portText = authority.substr(close + 2);
    } else {
        const auto colon = authority.rfind(':');
        if (colon == std::string_view::npos || colon == 0 || colon + 1 >= authority.size() ||
            authority.find(':') != colon) {
            return Error{ErrorCode::InvalidArgument,
                         "P2P address must be host:port; bracket IPv6 addresses"};
        }
        spec.host = authority.substr(0, colon);
        if (!isValidPlainHost(spec.host)) {
            return Error{ErrorCode::InvalidArgument, "invalid P2P host name"};
        }
        portText = authority.substr(colon + 1);
    }
    auto port = parseUnsigned<std::uint32_t>(portText, "port");
    if (!port || port.value() == 0 || port.value() > 65535) {
        return Error{ErrorCode::InvalidArgument, "P2P port must be between 1 and 65535"};
    }
    spec.port = static_cast<std::uint16_t>(port.value());

    std::set<std::string> seen;
    std::size_t offset = 0;
    while (offset < query.size()) {
        const auto separator = query.find('&', offset);
        const auto pair =
            query.substr(offset, separator == std::string_view::npos ? query.size() - offset
                                                                     : separator - offset);
        const auto equals = pair.find('=');
        if (equals == std::string_view::npos || equals == 0 || equals + 1 >= pair.size()) {
            return Error{ErrorCode::InvalidArgument, "invalid P2P connection query"};
        }
        const std::string key(pair.substr(0, equals));
        const auto value = pair.substr(equals + 1);
        if (!seen.insert(key).second) {
            return Error{ErrorCode::InvalidArgument, "duplicate P2P connection parameter: " + key};
        }
        if (key == "corpus") {
            if (!memory_sync::isCanonicalCorpusId(value)) {
                return Error{ErrorCode::InvalidArgument, "invalid P2P corpus id"};
            }
            spec.corpusId = std::string(value);
        } else if (key == "epoch") {
            auto epoch = parseUnsigned<std::uint64_t>(value, "epoch");
            if (!epoch || epoch.value() == 0) {
                return Error{ErrorCode::InvalidArgument, "P2P epoch must be positive"};
            }
            spec.corpusEpoch = epoch.value();
        } else if (key == "pin") {
            auto pin = normalizePeerSpkiPin(value);
            if (!pin) {
                return pin.error();
            }
            spec.peerPin = std::move(pin.value());
        } else if (key == "remember") {
            auto remember = parseRemember(value);
            if (!remember) {
                return remember.error();
            }
            spec.remember = remember.value();
        } else {
            return Error{ErrorCode::InvalidArgument, "unknown P2P connection parameter: " + key};
        }
        if (separator == std::string_view::npos) {
            break;
        }
        offset = separator + 1;
        if (offset == query.size()) {
            return Error{ErrorCode::InvalidArgument, "invalid trailing P2P query separator"};
        }
    }
    return spec;
}

class P2pManager::Impl {
public:
    Impl(P2pManagerOptions options, memory_sync::MemorySyncService& service,
         std::unique_ptr<PeerRegistry> registry)
        : options_(std::move(options)), service_(service), registry_(std::move(registry)),
          onDeviceOnly_(options_.onDeviceOnly) {}

    ~Impl() { stop(); }

    Result<void> start() {
        try {
            return startImpl();
        } catch (const std::exception& error) {
            stop();
            return Error{ErrorCode::InternalError,
                         std::string("p2p manager start threw: ") + error.what()};
        } catch (...) {
            stop();
            return Error{ErrorCode::InternalError, "p2p manager start threw an unknown exception"};
        }
    }

    Result<void> startImpl() {
        std::unique_lock<std::mutex> lifecycleLock(lifecycleMutex_);
        stopCompleteCv_.wait(lifecycleLock, [this] { return activeStops_ == 0; });
        if (started_) {
            return Result<void>();
        }
        cancelSignal_->store(false, std::memory_order_release);
        if (!isClientOnly()) {
            auto identity = TlsIdentity::fromPrivateKeyPem(options_.nodeId, options_.privateKeyPem);
            if (!identity) {
                return identity.error();
            }
            auto known = registry_->listPeers();
            if (!known) {
                return known.error();
            }
            std::vector<std::string> allowedPins;
            allowedPins.reserve(known.value().size());
            for (const auto& peer : known.value()) {
                allowedPins.push_back(peer.spkiPin);
            }
            listener_ = std::make_unique<P2pListener>(P2pListener::Options{
                .host = options_.listenHost,
                .port = options_.listenPort,
                .identity = std::move(identity.value()),
                .allowedPeerPins = std::move(allowedPins),
                // Unknown certificates reach the application handshake only under
                // the explicit legacy first-contact compatibility policy.
                .allowUnpinnedPeers = options_.allowFirstContact,
                .handshakeTimeout = options_.timeout,
                .sessionTimeout = options_.sessionTimeout,
                .maxConcurrentHandshakes = 32,
                .maxConcurrentSessions = 16,
                .onRejected =
                    [this](const Error& error) {
                        recordInboundFailure("transport", error.message);
                    },
                .canAdmitWork = options_.canAdmitInbound});
            listener_->setHandler(
                [this](P2pConnection connection) { handleInbound(std::move(connection)); });
            auto listening = listener_->start();
            if (!listening) {
                listener_.reset();
                return listening.error();
            }
        }
        stopRequested_ = false;
        started_ = true;
        reconnectThread_ = std::thread([this] {
            yams::setCurrentThreadName("yams-p2p-recon");
            try {
                reconnectLoop();
            } catch (const std::exception& error) {
                spdlog::error("[p2p] reconnect thread contained exception: {}", error.what());
            } catch (...) {
                spdlog::error("[p2p] reconnect thread contained unknown exception");
            }
        });
        return Result<void>();
    }

    void stop() noexcept {
        std::unique_ptr<P2pListener> listenerToStop;
        std::thread threadToJoin;
        {
            std::unique_lock<std::mutex> lifecycleLock(lifecycleMutex_);
            const bool onReconnectThread = reconnectThread_.joinable() &&
                                           reconnectThread_.get_id() == std::this_thread::get_id();
            const bool onInboundThread = (currentInboundHandlerOwner() == this);
            if (onReconnectThread || onInboundThread) {
                {
                    std::lock_guard<std::mutex> waitLock(reconnectMutex_);
                    stopRequested_.store(true, std::memory_order_release);
                }
                cancelSignal_->store(true, std::memory_order_release);
                started_.store(false, std::memory_order_release);
                reconnectCv_.notify_all();
                return;
            }
            if (!started_ && !listener_ && !reconnectThread_.joinable() && activeStops_ == 0) {
                return;
            }
            {
                std::lock_guard<std::mutex> waitLock(reconnectMutex_);
                stopRequested_.store(true, std::memory_order_release);
            }
            cancelSignal_->store(true, std::memory_order_release);
            started_.store(false, std::memory_order_release);
            listenerToStop = std::move(listener_);
            if (reconnectThread_.joinable()) {
                threadToJoin = std::move(reconnectThread_);
            }
            if (!listenerToStop && !threadToJoin.joinable()) {
                stopCompleteCv_.wait(lifecycleLock, [this] { return activeStops_ == 0; });
                return;
            }
            ++activeStops_;
        }
        reconnectCv_.notify_all();
        if (listenerToStop) {
            listenerToStop->stop();
            listenerToStop.reset();
        }
        if (threadToJoin.joinable()) {
            threadToJoin.join();
        }
        {
            std::lock_guard<std::mutex> lifecycleLock(lifecycleMutex_);
            --activeStops_;
        }
        stopCompleteCv_.notify_all();
    }

    Result<P2pSyncResult> connect(std::string_view connectionString) {
        if (auto allowed = checkOutboundAllowed(); !allowed) {
            return allowed.error();
        }
        auto spec = parseP2pConnectionString(connectionString);
        if (!spec) {
            return spec.error();
        }
        return connectAndRecord(spec.value(), std::nullopt, std::nullopt);
    }

    Result<P2pSyncResult> syncWithPeerOnce(std::string_view connectionString) {
        return connect(connectionString);
    }

    Result<std::vector<P2pSyncResult>> syncAllPeersOnce() {
        if (auto allowed = checkOutboundAllowed(); !allowed) {
            return allowed.error();
        }
        auto records = registry_->listPeers();
        if (!records) {
            return records.error();
        }
        std::vector<P2pSyncResult> results;
        std::optional<Error> lastError;
        for (const auto& peer : records.value()) {
            if (!peer.remembered || peer.endpoint.empty()) {
                continue;
            }
            if (auto allowed = checkOutboundAllowed(); !allowed) {
                if (!results.empty()) {
                    return results;
                }
                return allowed.error();
            }
            auto spec = parseP2pConnectionString(peer.endpoint);
            if (!spec) {
                lastError = spec.error();
                continue;
            }
            spec.value().remember = true;
            auto synced = connectAndRecord(spec.value(), peer.nodeId, peer.spkiPin);
            if (synced) {
                results.push_back(std::move(synced.value()));
            } else {
                lastError = synced.error();
            }
        }
        if (results.empty() && lastError.has_value()) {
            return *lastError;
        }
        return results;
    }

    Result<void> disconnect(std::string_view nodeId) {
        auto records = registry_->listPeers();
        if (!records) {
            return records.error();
        }
        for (const auto& peer : records.value()) {
            if (peer.nodeId == nodeId) {
                if (!peer.remembered) {
                    return {};
                }
                return registry_->updatePeerState(peer.nodeId, peer.corpusId, peer.corpusEpoch,
                                                  peer.lastSeenVersion, peer.lastConnectedMs,
                                                  peer.endpoint, false);
            }
        }
        return Error{ErrorCode::NotFound, "P2P peer is not registered"};
    }

    Result<void> enrollPeer(std::string_view nodeId, std::string_view spkiPin) {
        auto normalized = normalizePeerSpkiPin(spkiPin);
        if (!normalized) {
            return normalized.error();
        }
        if (auto enrolled = registry_->enrollOperatorPeer(nodeId, normalized.value()); !enrolled) {
            return enrolled.error();
        }
        std::lock_guard<std::mutex> lifecycleLock(lifecycleMutex_);
        if (listener_) {
            listener_->allowPeerPin(normalized.value());
        }
        return {};
    }

    Result<void> forget(std::string_view nodeId) { return registry_->removePeer(nodeId); }

    P2pInboundStats inboundStats() const {
        std::lock_guard<std::mutex> lock(inboundMutex_);
        return inbound_;
    }

    P2pOutboundStats outboundStats() const {
        std::lock_guard<std::mutex> lock(outboundMutex_);
        return outbound_;
    }

    Result<P2pLocalIdentity> localIdentity() const {
        auto identity = TlsIdentity::fromPrivateKeyPem(options_.nodeId, options_.privateKeyPem);
        if (!identity) {
            return identity.error();
        }
        return P2pLocalIdentity{.nodeId = options_.nodeId, .spkiPin = identity.value().spkiPin()};
    }

    Result<std::vector<PeerRegistryRecord>> peers() const { return registry_->listPeers(); }

    bool started() const noexcept { return started_.load(); }

    bool isListening() const noexcept {
        std::lock_guard<std::mutex> lifecycleLock(lifecycleMutex_);
        return listener_ != nullptr && listener_->started();
    }

    std::uint16_t boundPort() const noexcept {
        std::lock_guard<std::mutex> lifecycleLock(lifecycleMutex_);
        return listener_ ? listener_->boundPort() : 0;
    }

    P2pRoleMode roleMode() const noexcept { return options_.roleMode; }

    bool onDeviceOnly() const noexcept { return onDeviceOnly_.load(std::memory_order_acquire); }

    void setOnDeviceOnly(bool enabled) noexcept {
        onDeviceOnly_.store(enabled, std::memory_order_release);
    }

    Result<RouteDisposition> routeInboundEnvelope(const InboundSyncEnvelope& envelope) const {
        const auto router = options_.multiCorpusRouter;
        if (!router) {
            return RouteDisposition::Dispatched;
        }
        auto outcome = router->routeInbound(envelope);
        if (!outcome) {
            return outcome.error();
        }
        return outcome.value().disposition;
    }

    bool shouldPropagateTombstone(std::string_view corpusId) const {
        const auto router = options_.multiCorpusRouter;
        if (!router) {
            return true;
        }
        auto decision = router->evaluateOutboundTombstone(corpusId);
        return decision.has_value() && decision.value() == OutboundTombstoneDecision::Propagate;
    }

private:
    bool isClientOnly() const noexcept {
        return options_.clientOnly || options_.roleMode == P2pRoleMode::ClientOnly;
    }

    Result<void> checkOutboundAllowed() const {
        if (onDeviceOnly_.load(std::memory_order_acquire)) {
            return Error{ErrorCode::PermissionDenied,
                         "P2P outbound sync is disabled in on-device-only mode"};
        }
        if (stopRequested_.load(std::memory_order_acquire)) {
            return Error{ErrorCode::OperationCancelled, "P2P manager is stopping"};
        }
        if (options_.isCancelled && options_.isCancelled()) {
            return Error{ErrorCode::OperationCancelled, "P2P outbound sync cancelled"};
        }
        if (!admitP2pWork(options_.canAdmitWork)) {
            return Error{ErrorCode::ResourceExhausted,
                         "P2P outbound sync deferred by admission policy"};
        }
        return {};
    }
    PeerHandshakeConfig handshakeConfig() const {
        return makeHandshakeConfig(service_, options_.nodeId, options_.corpusId,
                                   options_.corpusEpoch, options_.allowFirstContact,
                                   options_.timeout);
    }

    Result<void> enforcePeerHistory(const PeerHandshakeResult& peer) {
        return p2p::enforcePeerHistory(service_, options_.nodeId, peer);
    }

    Result<P2pSyncResult> connectSpec(const P2pConnectionSpec& spec,
                                      const std::optional<std::string>& expectedNode,
                                      const std::optional<std::string>& expectedPin) {
        if (auto allowed = checkOutboundAllowed(); !allowed) {
            return allowed.error();
        }
        if (spec.corpusId && *spec.corpusId != options_.corpusId) {
            return Error{ErrorCode::InvalidArgument, "P2P connection corpus differs from daemon"};
        }
        if (spec.corpusEpoch && *spec.corpusEpoch != options_.corpusEpoch) {
            return Error{ErrorCode::InvalidArgument, "P2P connection epoch differs from daemon"};
        }
        auto identity = TlsIdentity::fromPrivateKeyPem(options_.nodeId, options_.privateKeyPem);
        if (!identity) {
            return identity.error();
        }
        const std::string pin = spec.peerPin.value_or(expectedPin.value_or(std::string{}));
        auto connection = p2pConnect(
            P2pClientOptions{.host = spec.host,
                             .port = spec.port,
                             .identity = std::move(identity.value()),
                             .expectedPeerPin = pin,
                             .allowUnpinnedPeer = pin.empty() && options_.allowFirstContact,
                             .connectTimeout = options_.timeout,
                             .handshakeTimeout = options_.timeout,
                             .sessionTimeout = options_.sessionTimeout});
        if (!connection) {
            return connection.error();
        }
        auto config = handshakeConfig();
        config.allowFirstContact = !expectedNode.has_value() && options_.allowFirstContact;
        auto handshake = initiatePeerHandshake(connection.value(), config, *registry_);
        if (!handshake) {
            return handshake.error();
        }
        if (expectedNode && handshake.value().peerNodeId != *expectedNode) {
            return Error{ErrorCode::Unauthorized, "P2P endpoint identity changed"};
        }
        if (const auto peerPubKey = connection.value().peerPublicKeyPem(); !peerPubKey.empty()) {
            if (auto enrolled = service_.enrollRuntimePeer(handshake.value().peerNodeId, peerPubKey,
                                                           memory_sync::SyncRole::Writer);
                !enrolled) {
                spdlog::warn("[p2p] failed to enroll outbound peer writer key for {}: {}",
                             handshake.value().peerNodeId, enrolled.error().message);
            }
        }
        if (auto history = enforcePeerHistory(handshake.value()); !history) {
            return history.error();
        }
        auto exchanged = initiateDeltaExchange(connection.value(), service_, handshake.value(),
                                               DeltaExchangeOptions{.maxDeltasPerBatch = 128,
                                                                    .maxBatches = 4096,
                                                                    .timeout = options_.timeout});
        if (!exchanged) {
            return exchanged.error();
        }
        if (auto history = enforcePeerHistory(handshake.value()); !history) {
            return history.error();
        }
        auto persisted = registry_->updatePeerState(handshake.value().peerNodeId, options_.corpusId,
                                                    options_.corpusEpoch, service_.currentVersion(),
                                                    unixTimeMs(), spec.endpoint(), spec.remember);
        if (!persisted) {
            return persisted.error();
        }
        return P2pSyncResult{.peerNodeId = handshake.value().peerNodeId,
                             .peerPin = handshake.value().peerSpkiPin,
                             .deltasSent = exchanged.value().deltasSent,
                             .deltasReceived = exchanged.value().deltasReceived,
                             .merged = exchanged.value().merged,
                             .quarantined = exchanged.value().quarantined};
    }

    // Outbound sessions abort on any failure and are retried by the reconnect loop; count and
    // log them like inbound ones so a failing direction is visible.
    Result<P2pSyncResult> connectAndRecord(const P2pConnectionSpec& spec,
                                           const std::optional<std::string>& expectedNode,
                                           const std::optional<std::string>& expectedPin) {
        auto result = connectSpec(spec, expectedNode, expectedPin);
        std::lock_guard<std::mutex> lock(outboundMutex_);
        ++outbound_.sessions;
        if (!result) {
            ++outbound_.failures;
            outbound_.lastFailure =
                expectedNode.value_or(spec.endpoint()) + ": " + result.error().message;
            outbound_.lastFailureUnixMs =
                static_cast<std::uint64_t>(std::max<std::int64_t>(0, unixTimeMs()));
            spdlog::warn("[p2p] outbound session to {} failed: {}",
                         expectedNode.value_or(spec.endpoint()), result.error().message);
        }
        return result;
    }

    void handleInbound(P2pConnection connection) {
        struct InboundOwnerGuard {
            const Impl* previous;
            explicit InboundOwnerGuard(const Impl* owner) : previous(currentInboundHandlerOwner()) {
                currentInboundHandlerOwner() = owner;
            }
            ~InboundOwnerGuard() { currentInboundHandlerOwner() = previous; }
        } ownerGuard(this);

        detail::ConnectionFrameSource frames(connection);
        auto combinedCancelled = [this]() -> bool {
            return stopRequested_.load(std::memory_order_acquire) ||
                   (cancelSignal_ && cancelSignal_->load(std::memory_order_acquire)) ||
                   (options_.cancellationSignal &&
                    options_.cancellationSignal->load(std::memory_order_acquire)) ||
                   (options_.isCancelled && options_.isCancelled());
        };
        auto outcome = detail::runInboundSession(
            frames, detail::channelIdentity(connection), service_, *registry_,
            detail::InboundSessionOptions{.nodeId = options_.nodeId,
                                          .corpusId = options_.corpusId,
                                          .corpusEpoch = options_.corpusEpoch,
                                          .allowFirstContact = options_.allowFirstContact,
                                          .timeout = options_.timeout,
                                          .sessionTimeout = options_.sessionTimeout,
                                          .canAdmitInbound = options_.canAdmitInbound,
                                          .isCancelled = std::move(combinedCancelled),
                                          .cancellationSignal = options_.cancellationSignal
                                                                    ? options_.cancellationSignal
                                                                    : cancelSignal_,
                                          .onRemoteSearch = options_.onRemoteSearch,
                                          .onRemoteFetch = options_.onRemoteFetch});
        // The outcome used to be discarded, so a rejected or failed inbound peer left no trace.
        if (outcome.result) {
            std::lock_guard<std::mutex> lock(inboundMutex_);
            ++inbound_.sessions;
            return;
        }
        recordInboundFailure(detail::inboundStageName(outcome.stage),
                             outcome.result.error().message);
    }

    // Inbound sessions refused by the transport (TLS, pin, capacity) and those that fail after
    // it both count; the stage says where.
    void recordInboundFailure(std::string_view stage, const std::string& message) {
        std::lock_guard<std::mutex> lock(inboundMutex_);
        ++inbound_.sessions;
        ++inbound_.failures;
        inbound_.lastFailureStage = std::string(stage);
        inbound_.lastFailure = message;
        inbound_.lastFailureUnixMs =
            static_cast<std::uint64_t>(std::max<std::int64_t>(0, unixTimeMs()));
        spdlog::warn("[p2p] inbound session failed at {}: {}", inbound_.lastFailureStage,
                     inbound_.lastFailure);
    }

    void reconnectLoop() {
        struct RetryState {
            unsigned failures{0};
            std::chrono::steady_clock::time_point nextAttempt;
        };
        std::unordered_map<std::string, RetryState> retries;
        std::unique_lock<std::mutex> waitLock(reconnectMutex_);
        while (!stopRequested_) {
            if (reconnectCv_.wait_for(waitLock, options_.reconnectInterval,
                                      [this] { return stopRequested_.load(); })) {
                break;
            }
            waitLock.unlock();
            try {
#if YAMS_DAEMON_TEST_HOOKS_ENABLED
                invokeReconnectLoopHook();
#endif
                YAMS_ZONE_SCOPED_N("p2p.reconnect.cycle");
                if (onDeviceOnly_.load(std::memory_order_acquire) ||
                    (options_.isCancelled && options_.isCancelled()) ||
                    !admitP2pWork(options_.canAdmitWork)) {
                    spdlog::debug("[p2p] deferring reconnect cycle (on_device_only={})",
                                  onDeviceOnly_.load(std::memory_order_acquire));
                    waitLock.lock();
                    continue;
                }
                auto records = registry_->listPeers();
                if (records) {
                    for (const auto& peer : records.value()) {
                        if (stopRequested_ || !peer.remembered || peer.endpoint.empty()) {
                            continue;
                        }
                        auto& retry = retries[peer.nodeId];
                        const auto now = std::chrono::steady_clock::now();
                        if (retry.nextAttempt > now) {
                            continue;
                        }
                        auto spec = parseP2pConnectionString(peer.endpoint);
                        if (!spec) {
                            continue;
                        }
                        spec.value().remember = true;
                        auto connected = connectAndRecord(spec.value(), peer.nodeId, peer.spkiPin);
                        if (connected) {
                            retries.erase(peer.nodeId);
                            continue;
                        }
                        retry.failures = std::min(retry.failures + 1U, 6U);
                        const auto multiplier = std::int64_t{1} << retry.failures;
                        const std::chrono::milliseconds delay{options_.reconnectInterval.count() *
                                                              multiplier};
                        const auto jitterWindow =
                            std::max<std::int64_t>(1, options_.reconnectInterval.count() / 4);
                        const std::chrono::milliseconds jitter{
                            static_cast<std::int64_t>(std::hash<std::string>{}(peer.nodeId) %
                                                      static_cast<std::size_t>(jitterWindow))};
                        retry.nextAttempt =
                            now + std::min(delay + jitter,
                                           std::chrono::duration_cast<std::chrono::milliseconds>(
                                               kP2pMaxReconnectInterval));
                    }
                }
            } catch (const std::exception& error) {
                spdlog::warn("[p2p] reconnect iteration contained exception: {}", error.what());
            } catch (...) {
                spdlog::warn("[p2p] reconnect iteration contained unknown exception");
            }
            waitLock.lock();
        }
    }

    static const Impl*& currentInboundHandlerOwner() noexcept {
        thread_local const Impl* owner = nullptr;
        return owner;
    }

    P2pManagerOptions options_;
    memory_sync::MemorySyncService& service_;
    std::unique_ptr<PeerRegistry> registry_;
    mutable std::mutex lifecycleMutex_;
    std::condition_variable stopCompleteCv_;
    std::size_t activeStops_{0};
    mutable std::mutex inboundMutex_;
    mutable std::mutex outboundMutex_;
    P2pInboundStats inbound_;
    P2pOutboundStats outbound_;
    std::mutex reconnectMutex_;
    std::condition_variable reconnectCv_;
    std::unique_ptr<P2pListener> listener_;
    std::thread reconnectThread_;
    std::shared_ptr<std::atomic<bool>> cancelSignal_{std::make_shared<std::atomic<bool>>(false)};
    std::atomic<bool> started_{false};
    std::atomic<bool> stopRequested_{false};
    std::atomic<bool> onDeviceOnly_{false};
};

Result<std::unique_ptr<P2pManager>> P2pManager::create(P2pManagerOptions options,
                                                       memory_sync::MemorySyncService& service) {
    if (options.clientOnly) {
        options.roleMode = P2pRoleMode::ClientOnly;
    } else if (options.roleMode == P2pRoleMode::ClientOnly) {
        options.clientOnly = true;
    }
    if (options.nodeId.empty() || !memory_sync::isCanonicalCorpusId(options.corpusId) ||
        options.corpusEpoch == 0 || options.privateKeyPem.empty() || options.databasePath.empty() ||
        options.reconnectInterval <= std::chrono::milliseconds::zero() ||
        options.reconnectInterval > kP2pMaxReconnectInterval ||
        options.timeout <= std::chrono::milliseconds::zero() ||
        options.timeout > kP2pMaxOperationTimeout ||
        options.sessionTimeout <= std::chrono::milliseconds::zero() ||
        options.sessionTimeout > kP2pMaxSessionTimeout) {
        return Error{ErrorCode::InvalidArgument, "invalid P2P manager configuration"};
    }
    if (!service.directP2pReady(options.nodeId, options.corpusId, options.corpusEpoch)) {
        return Error{ErrorCode::InvalidArgument,
                     "direct P2P requires a fully recovered writer-authenticated service with "
                     "matching node, corpus, and epoch"};
    }
    auto identity = TlsIdentity::fromPrivateKeyPem(options.nodeId, options.privateKeyPem);
    if (!identity) {
        return identity.error();
    }
    auto registry = PeerRegistry::open(options.databasePath, options.maxPeers);
    if (!registry) {
        return registry.error();
    }
    return std::unique_ptr<P2pManager>{new P2pManager(
        std::make_unique<Impl>(std::move(options), service, std::move(registry.value())))};
}

P2pManager::P2pManager(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
P2pManager::~P2pManager() = default;
Result<void> P2pManager::start() {
    return impl_->start();
}
void P2pManager::stop() noexcept {
    impl_->stop();
}
bool P2pManager::started() const noexcept {
    return impl_->started();
}
bool P2pManager::isListening() const noexcept {
    return impl_->isListening();
}
std::uint16_t P2pManager::boundPort() const noexcept {
    return impl_->boundPort();
}
P2pRoleMode P2pManager::roleMode() const noexcept {
    return impl_->roleMode();
}
bool P2pManager::onDeviceOnly() const noexcept {
    return impl_->onDeviceOnly();
}
void P2pManager::setOnDeviceOnly(bool enabled) noexcept {
    impl_->setOnDeviceOnly(enabled);
}
Result<P2pSyncResult> P2pManager::connect(std::string_view connectionString) {
    return impl_->connect(connectionString);
}
Result<P2pSyncResult> P2pManager::syncWithPeerOnce(std::string_view connectionString) {
    return impl_->syncWithPeerOnce(connectionString);
}
Result<std::vector<P2pSyncResult>> P2pManager::syncAllPeersOnce() {
    return impl_->syncAllPeersOnce();
}
Result<void> P2pManager::disconnect(std::string_view nodeId) {
    return impl_->disconnect(nodeId);
}
Result<void> P2pManager::enrollPeer(std::string_view nodeId, std::string_view spkiPin) {
    return impl_->enrollPeer(nodeId, spkiPin);
}
Result<void> P2pManager::forget(std::string_view nodeId) {
    return impl_->forget(nodeId);
}
Result<P2pLocalIdentity> P2pManager::localIdentity() const {
    return impl_->localIdentity();
}
P2pInboundStats P2pManager::inboundStats() const {
    return impl_->inboundStats();
}
P2pOutboundStats P2pManager::outboundStats() const {
    return impl_->outboundStats();
}
Result<RouteDisposition>
P2pManager::routeInboundEnvelope(const InboundSyncEnvelope& envelope) const {
    return impl_->routeInboundEnvelope(envelope);
}
bool P2pManager::shouldPropagateTombstone(std::string_view corpusId) const {
    return impl_->shouldPropagateTombstone(corpusId);
}
Result<std::vector<PeerRegistryRecord>> P2pManager::peers() const {
    return impl_->peers();
}

#if YAMS_DAEMON_TEST_HOOKS_ENABLED
void P2pManager::testing_setReconnectLoopHook(std::function<void()> hook) {
    std::lock_guard<std::mutex> lock(gReconnectLoopHookMutex);
    gReconnectLoopHook = std::move(hook);
}
#endif

} // namespace yams::daemon::p2p
